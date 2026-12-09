# Reftable 制品分支：跨进程读视图、发布与对象库整理接口

本目录新增了一组面向 **SHA-1 Reftable 裸仓** 的 Python 接口，让构建、发布和
对象库整理可以在同一台 Linux 主机的不同进程中协作。实现位于：

- `dulwich/artifact_service.py`（规范实现）
- `artifact_service.py`（推荐的顶层导入垫片）
- `artifact_store.py`、`artifact_repository.py`、`artifact_lifecycle.py`、
  `release_service.py`、`build_view.py`（常用别名垫片）
- `tests/test_artifact_service.py`（生命周期、跨进程锁、并发重试、CLI 测试）

所有协作状态都放在仓库内的 `.artifact-service/`：

```text
<repo>/
  config                         # extensions.refStorage = reftable
  objects/                       # Git 对象与 pack
  reftable/                      # Dulwich/Git Reftable 引用表
  .artifact-service/
    locks/
      mutation.lock              # 发布/切分支/GC 稳定切换的互斥锁
      registry.lock               # 视图注册与 GC 最终枚举的锁
      gc.lock                     # 同一时刻只允许一个 GC
    views/<view-id>.json          # 打开时的分支快照和完整对象闭包
    views/<view-id>.live          # 持有者进程的 flock，用于识别崩溃租约
    receipts/<receipt-id>.json    # 成功发布/切分支回执
    gc-runs/<run-id>/journal.json # GC 阶段日志
```

锁使用 POSIX `flock`。进程正常关闭视图时删除租约；进程被 `kill -9` 后内核释放
锁，下一次 GC 会把失去持有者的租约视为陈旧租约并回收。

## 导入

在当前源码检出中运行测试或脚本时使用：

```bash
PYTHONPATH=/workspace python3 your_script.py
```

或在 Python 中：

```python
import sys
sys.path.insert(0, "/workspace")

from artifact_service import (
    ArtifactRepository,
    open_read_view,
    publish_release,
    switch_branch,
    collect_garbage,
)
```

也可以直接使用 Dulwich 包路径：

```python
from dulwich.artifact_service import ArtifactRepository
```

## 1. 创建或打开 Reftable 裸仓

如果目标仓库已经由支持 Reftable 的 Dulwich/Git 创建，直接打开即可：

```python
repo = ArtifactRepository("/srv/artifacts/objects.git")
print(repo.snapshot_refs().to_dict())
```

需要一个新的 SHA-1 Reftable 裸仓时：

```python
from artifact_service import create_repository

repo = create_repository("/srv/artifacts/objects.git", branch="main")
```

该辅助函数会写入 `core.repositoryformatversion = 1` 与
`extensions.refStorage = reftable`，创建 `objects/` 结构，并在 Reftable 中写入
指向 `refs/heads/main` 的 `HEAD` 符号引用。

## 2. 构建进程：持久读视图

```python
with repo.open_view() as view:
    # 打开瞬间的所有普通分支：{"main": "<commit>", "release/1": "<commit>"}
    print(view.branches)
    print("HEAD:", view.head_branch, view.head_commit)

    # 读取打开时快照中的提交对象（Dulwich Commit）
    commit = view.get_commit("main")
    print(commit.id.decode(), commit.message)

    # 遍历该提交可达的全部提交
    for old_commit in view.iter_commits("main"):
        print(old_commit.id.decode())

    # 列出根树中的文件（递归）
    for entry in view.list_files("main"):
        print(entry.path, oct(entry.mode), entry.oid)

    # 读取文件；默认使用视图打开时的 HEAD 分支
    data = view.read_file("src/app.py")
    text = view.read_text("README.md", ref="main")

    # 也可以显式读取快照闭包中的某个提交
    data = view.read_file("src/app.py", commit=old_commit_id)
```

视图在打开时：

1. 物化一份 Reftable 引用快照；
2. 列出所有 `refs/heads/*` 与 `HEAD` 解析到的提交；
3. 遍历这些提交可达的 commit/tree/blob/tag，得到完整对象闭包；
4. 将分支快照和对象 ID 列表原子写入 `views/<id>.json`；
5. 在 `<id>.live` 上持有进程级 `flock`。

因此，即使发布者随后用没有共同祖先的新提交替换分支，甚至 GC 重写了包含旧对象
的 pack，持有中的视图仍能从新的规范 pack 或尚未删除的旧数据源读到原版本。视图
关闭后，其保护集合才不再参与后续 GC。

模块级便捷函数会为视图创建独立的仓库句柄，并在 `view.close()` 时关闭：

```python
view = open_read_view("/srv/artifacts/objects.git")
try:
    print(view.branches)
    print(view.read_text("VERSION"))
finally:
    view.close()
```

列出其他进程打开的视图：

```python
from artifact_service import list_read_views

for info in list_read_views(repo):
    print(info.view_id, info.branches, info.object_count, info.live)
```

## 3. 发布者：带预期旧提交的 CAS 发布

```python
receipt = repo.publish(
    branch="main",                 # 也接受 "refs/heads/main"
    expected_old="6551fd38...",   # 发布前看到的分支提交；不匹配则抛 RefCASConflict
    new_commit="82a3a690...",    # 本次发布的新提交 ID
    objects="/tmp/new-objects.pack",
)

print(receipt.commit)
print(receipt.previous_commit)
print(receipt.object_count_verified)
print(receipt.receipt_id)
```

`objects` 支持以下形式：

- `.pack` 文件路径或类文件二进制流（标准 Git pack）；
- `.bundle` Git bundle 路径/流；
- 一个 Git 仓库目录或对象库目录（会复制 `new_commit` 的闭包，或全部对象）；
- `bytes`（pack 数据）；
- Dulwich `ShaFile` 对象、`(oid, type_num, payload)` /
  `(oid, type_name, payload)` 三元组、对象字典或可迭代对象；
- `None`：假定新对象已经在仓库对象库中。

发布流程在同一把跨进程 `mutation.lock` 内完成：

1. 读取当前分支并与 `expected_old` 比较；
2. 导入本次新增 Git 对象（pack/bundle 经 Dulwich 索引和校验，对象写入是
   内容寻址且原子可见的）；
3. 遍历并加载 `new_commit` 的整段提交历史、目录树和文件，任何缺失/损坏都会
   抛出 `ObjectClosureError`，且不会移动分支；
4. 再次检查并调用 Reftable 的 `set_if_equals` 完成 CAS 提交；
5. 原子写入回执 JSON。

成功返回即表示引用已提交并持久化；发布进程随后退出，重新打开仓库仍会看到该
分支。若进程在引用提交前被杀，重开所见为发布前版本；若在 Reftable 列表原子
切换后被杀但尚未打印确认，重开所见为发布后版本，且其引用闭包在移动前已完整
校验。两种情况下不会出现分支指向缺失对象。

命令行等价操作：

```bash
python3 /workspace/artifact_service.py publish \
  --repo /srv/artifacts/objects.git \
  --branch main \
  --expected-old 6551fd38... \
  --new-commit 82a3a690... \
  --objects /tmp/new-objects.pack
```

输出为包含 `commit`、`previous_commit`、`receipt_id` 等字段的 JSON。

## 4. 发布者：把分支切到库中已有但无分支引用的提交

```python
move = repo.switch_branch(
    branch="hotfix",
    commit="dangling-commit-id",
    expected_old="<optional current commit>",
)
```

该操作同样先验证目标提交的完整闭包，再做 Reftable CAS。它对应整理期间允许的
“把分支切到仍在库中、原本没有分支引用的提交”。

CLI：

```bash
python3 /workspace/artifact_service.py switch \
  --repo /srv/artifacts/objects.git \
  --branch hotfix \
  --commit <existing-commit> \
  --expected-old <current-commit>
```

## 5. 对象库整理：按当前分支和活动视图回收

```python
report = repo.gc()
print(report.to_dict())
```

或：

```bash
python3 /workspace/artifact_service.py gc --repo /srv/artifacts/objects.git
```

GC 的保护集合是以下闭包的并集：

- 所有普通分支 `refs/heads/*` 以及 `HEAD` 解析目标；
- 所有仍持有 `.live` 锁的读视图记录的完整对象集合；
- 视图租约中的根提交也会重新遍历，作为防御性校验。

GC 算法：

1. 获取全局 `gc.lock`，保证同一主机只有一个收集器；
2. 清理已死亡运行遗留的 `.gc-*.tmp` 和无索引临时 pack；
3. 快照引用和活动租约，计算受保护闭包；
4. 用 Dulwich pack writer/index writer 把受保护对象写入一个新的规范 pack
   （`objects/pack/pack-<pack-checksum>.pack/.idx`），并校验索引和校验和；
5. 获取 `mutation.lock` 和 `registry.lock`，重新读取并发状态：
   - 若期间有发布、切分支或新视图注册，保护集合发生变化，则释放锁并以最新
     状态重建候选 pack，最多重试 `max_attempts` 次；
   - 若状态稳定，确认候选 pack 包含完整保护闭包；
6. 在锁内删除候选 pack 之外的所有旧 pack/sidecar，以及主对象目录中的全部
   松散对象（受保护松散对象已复制进候选 pack；未受保护松散对象直接回收）；
7. 刷新 pack 缓存并再次遍历受保护根，确认新 pack 可完整服务。

因此：

- 只被旧分支引用、且没有活动视图的松散对象会被删除；
- 与保留对象位于同一 pack 的垃圾对象会通过“复制保留闭包到新 pack + 删除旧
  pack”真正回收，而不是只删除松散文件；
- 不同时间打开的视图各自携带自己的闭包，GC 取并集而不是只保护最新视图；
- 最后一个相关视图关闭后，下一次无并发写入的 GC 会删除上一版规范 pack 并
  生成只含当前分支/新视图的新 pack；
- 两个分支或新旧视图共享的 blob/tree/commit 只要仍被任一受保护根引用就会
  保留并继续可读。

整理期间的并发发布不会破坏安全性。GC 的昂贵 pack 构建阶段不持有
`mutation.lock`；发布可以在此期间完成。GC 在最终稳定切换点重新计算状态，
发现变化后重试。若发布恰好在最终临界区等待，它会在本次稳定切换完成后立即
继续；所有已确认发布的引用和对象在 GC 结束后均可读。

## 6. 崩溃模型

- 视图租约 JSON 使用临时文件 + `os.replace` 原子发布；`.live` 锁随进程
  存活，进程被杀后内核释放 `flock`。
- 发布对象先进入 Git 对象存储的临时 pack/松散文件，再原子发布；引用更新是
  Reftable 不可变表 + `tables.list` 原子替换。
- GC 候选 pack/idx 先以 `.gc-<run>-*.tmp` 写入并 fsync，再原子改名为
  `pack-<checksum>.pack/.idx`；候选校验通过后才删除旧数据。
- GC 被杀在写候选阶段时，对象库仍是旧状态；被杀在删除阶段时，完整候选 pack
  已经存在，活动构建可从候选或未删除的旧数据源读取，新进程也能读取已确认
  制品并继续发布/GC。
- 下一次 GC 获取 `gc.lock` 后会清理旧临时文件，并基于当前引用和租约重新生成
  规范 pack；不依赖上次 GC 的中间计划。

## 7. 测试

```bash
PYTHONPATH=/workspace python3 -m unittest tests.test_artifact_service -v
```

覆盖内容包括：

- Reftable 仓库创建和分支快照；
- 无共同祖先的 CAS 发布、错误 expected old 拒绝；
- pack 形式新对象导入和不完整闭包拒绝；
- 新旧视图快照隔离与文件/历史读取；
- GC 在视图打开期间保留旧闭包、关闭后回收旧松散/pack 对象；
- 共享文件继续可读；
- 切到库中无分支引用的提交并在 GC 后保留；
- GC 构建期间并发发布 + 切分支导致的重试；
- CLI 子进程发布、查询和 GC，以及进程退出后重开可见性。

跨进程租约和 `SIGKILL` 恢复还通过独立的多进程/子进程压力流程手动验证：
活动视图子进程在 GC 父进程运行期间持续读取原文件；GC CLI 在
`building-pack` 阶段被 `SIGKILL` 后，读取进程结果不变，新进程可发布新版本，
随后的恢复 GC 成功完成。
