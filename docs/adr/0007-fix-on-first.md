# ADR-0007 先修 O(N)，再谈规模

- **状态**：Accepted（验收条件「五处退化都有界或被修」已满足：#1 有界、#2/#3/#5 已修；#4 因 insula 不使用 cordis 事件而 N/A，纪律保留于 `BENCHMARK.md` 第 4 处。第 2 处 2026-10-01 修掉后经 cordis v0.3.0 + insula v0.1.0 发货，见下方「更新」）
- **记录日期**：2026-09-18
- **落实于**：`BENCHMARK.md`、`tenant`、`caps`、`cmd/insula`，以及 **cordis 侧**的索引改造

## 背景

`BENCHMARK.md` 列出五处 O(N) 退化。其中：

- **第 1 处**（`Wait` 的全量扫描，经 `Loader.Load` 暴露）藏在「看起来无害」的 `Load()` 里。一个很自然的写法——每次开通租户调一次 `Load`——会让每次开通都扫描全部 fiber。**这个成本随平台成长而增长，在几百租户的压测环境里完全测不出来，上线半年后才爆。**
- **第 2、3 处**（slice splice 导致的 O(N²) 注销）同样必然暴露，同样在小规模压测中看不出来。

它们的共同性质是：**失败是沉默的，且延迟到规模之后**。

## 决定

在任何规模承诺之前，先做这四件事：

1. **平台侧禁用每租户 `Load` / `Wait`，改为批量提交。** 规则：租户开通 / 变更 / 注销一律走 `EntryTree.Create`/`Update`/`Remove`，在一个 `DoSync` 批次里处理一批租户，`Wait` **最多每批一次**。
2. **为 `Runtime.fibers` 与 `Reflect.index` 引入墓碑压缩或改 map。**
3. **事件名租户命名空间化**（`t:<hash>/session.created`），不让人数众多的租户挂同一个 cordis 事件名。
4. **补上五个体量级基准并进 CI 作为门禁。**

## 后果

**更容易：**

- 性能特征从「随规模暗中劣化」变成「有回归测试守住的线性」。
- 规模上限变成可计算量（见 `BENCHMARK.md` 的容量一节）。

**更困难：**

- ②③ 需要改 **cordis 本体**，会触及已通过的测试与语义约定（如 `Registry.Runtimes()` 的返回顺序、依赖通知顺序），必须逐条回归。
- ③ 在一个不使用 cordis 事件的平台上不适用——但那条纪律仍然要在文档里留着，因为下一个使用者可能会用。

## 落实位置

| 项 | 位置 |
| --- | --- |
| ① 批量提交 | `tenant.Manager.Provision` / `Deprovision`（整批一次 `DoSync` + 一次 `Wait`）；`BENCHMARK.md` 的 `BenchmarkWaitScan` 是这条纪律的**回归守卫** |
| ② 索引 | cordis `reflect.go`：`index` 改为 `map[isolateKey][]*Fiber` |
| ④ 基准 | `tenant/tenant_bench_test.go`（`BenchmarkTenantProvision` / `TenantTeardownAll` / `WaitScan` / `FiberFootprint`）+ `caps/caps_bench_test.go`（`BenchmarkEventFanout`，两族：`in_realm` / `cross_realm`） |
| ④ CI | `.github/workflows/ci.yml` |
| 显式报告 | `cmd/insula demo` 第 6、7 步把自检覆盖与指标计数打出来，让「门禁有没有真的跑」可见 |

## 更新

### 2026-09-27

四项的逐条现状：

| 项 | 现状 |
| --- | --- |
| ① 批量提交 | **已落地。** `Manager.Provision` / `Deprovision` 对整批只做一次 `DoSync` + 一次 `Wait`。`BenchmarkWaitScan` 单独量那次扫描（n=10000 时约 11 ns/fiber） |
| ② 索引 | **部分落地。** `Reflect.index` 改为按隔离域分桶（键与 `store` 同构）。**`Runtime.fibers` 仍是 slice splice，未改** |
| ③ 事件命名空间化 | **在 insula 上不适用。** insula 一行 cordis 的 `Emit`/`On` 都没用（可 grep 验证），因此这条通路的 O(N) 不在平台热路径上。纪律保留在 `BENCHMARK.md` 的第 4 处退化里 |
| ④ 基准进 CI | **已落地。** 六个基准 + `demo` 冒烟进 `ci.yml`；独立的 `bench` job 便于单跑 |

### ② 为什么不只是「改成 map」

原计划是「墓碑压缩或改 map」。实际做法是**换桶键**，因为实测剖面显示问题不在容器的常数，而在**键的语义**：

`index` 原本按服务**名**分桶，于是「谁需要被通知」必须先取全量再逐个用隔离域过滤。这让一次域内服务变更的代价正比于**全部域**的订阅者总数。

修法的判据是一句话：**索引的键必须与 `store` 同构**——问「该通知谁」的键，必须与解析会命中的键是同一个。改成 `map[isolateKey][]*Fiber` 之后：

| N | 修复前 ns/租户 | 修复后 | 改善 |
| --- | --- | --- | --- |
| 100 | 85 116 | 29 378 | 2.9× |
| 1 000 | 285 324 | 30 821 | 9.3× |
| 10 000 | 8 197 214（82 秒、4.5 GB） | 47 986 | **171×** |

跨域通知：R=10000 时 1 975 µs → 72 µs（27.4×）。

**这条改动同时修掉了一个潜伏 bug**：`internal/service` 事件的载荷原本用 `getImpl(provider, name)` 取，没有校验「解析到的实现是否真由该 provider 注册」。组件在派生上下文里 `Isolate` 之后再 `Provide` 时，注册键 ≠ 自身上下文的键，于是监听器收到 `nil`。改成查注册记录 `r.store[key]`。

### 为什么状态仍是 Proposed

`Runtime.fibers` 的 slice splice（第 2 处）还在，而它正是 `BenchmarkTenantTeardownAll` 那条 ≈N^1.31 曲线的可疑来源。这条 ADR 的验收条件是「五处退化都有界或被修」，现在只完成了其中最有杀伤力的一处。

**建议：把 ② 的 `Runtime.fibers` 一项做完，再转 Accepted。** 在那之前，分片（[ADR-0002](0002-app-shard-pool.md)）是这些 O(N) 的**缓解**手段，不是修复。

### 2026-09-29 —— ② 与门禁二的实测归因

第 ② 项在本条 ADR 里一直挂着「可疑来源」四个字，没有被测量隔离出来。现在隔离出来了，
结论与原文的猜测**在机制上一致、在优先级上相反**。

**先修仪器。** 门禁二此前的读数取自 `-cpu 1`。`GOMAXPROCS=1` 时回收器没有第二个 `P` 可以
挂标记，于是计时窗口内触发的每一次标记协助都由被测 goroutine 自付，而账单正比于活跃堆、
即正比于 `N`——偏差恰好沿规模轴增长。同一个 N=1000 的注销点在 `-cpu 1`+GC 开下读作
25 149 ns/租户，`GOGC=off` 下读作 7 704；同一构建、同一 `N`、`alloc/op` 完全相同。
按 §「原文不动，行数会漂移」的惯例，本 ADR 不修改上方 09-27 表里已记录的读数，
只在此声明其口径，并给出按修正配置重取的一组：

| N | 修复前 | 09-27 读数（`-cpu 1`、`3x`、3 次） | 09-29 重取（`GOGC=off`、`1x`、5 次） |
| --- | --- | --- | --- |
| 100 | 85 116 | 29 378 | 27 209 |
| 1 000 | 285 324 | 30 821 | 17 620 |
| 10 000 | 8 197 214（82 秒、4.5 GB） | 47 986 | 27 818 |

**机制被确认。** 配平总工作量的一对剖面（两边各 50 000 次注销：N=1000 × `50x` 与
N=10000 × `5x`）里，`cordis.(*Runtime).remove` 在 N=1000 时占 0.5%，N=10000 时占 7.42%；
`-peek` 显示其中 **92.59% 是 `runtime.typedslicecopy`**，调用者是
`Registry.PluginInject.func1.(*Runtime).add.3`——也就是**回收期**，在计时窗口之内。
**第 2 处的 splice 就是门禁二的成因**，其指数按重取数据为 **≈1.37**（09-27 记录为 ≈1.31，
形状一致）。

原文有两句判断在此撤回：「没有被测量隔离出来」、「在 N=10000 处只占总量的一小部分」。
两句都读自一个 `-cpu 1` 剖面，而那里 GC 协助随 `N` 增长，把其它每一帧的份额都压了下去。

成立的结构前提是 `Runtime` 的**键**：

```go
// Runtime 同一 Component 的全部运行时实例集合。
type Runtime struct {
    plugin *Component
    fibers []*Fiber // 整个 App 里该插件的全部实例
}
```

`Runtime` 按 `*Component` 键，**不按租户**。当某插件每租户实例化一份时，这一个 slice 里就是
N 条，于是 `remove` 对它既线性扫描、又整尾拼接。此前本 ADR 判断「这个机制不成立」——
那个判断是错的。

**但优先级要调。** 同一次测量还给出另一项。`cordis.(*EntryTree).Resolve` 在 N=10000 的
剖面里占 5.22%，在 N=1000 时不到一个采样。按调用者读，它 100% 来自
`tenant.(*Manager).verifyAssembly`，而那里位于 **`Provision` 内部**——是被 `StopTimer`
排除在计时之外、但仍在剖面之内的开通阶段工作：

| 退化 | 落在哪道门禁 | 调用者 | N=10000 剖面份额 |
| --- | --- | --- | --- |
| 第 2 处 `Runtime.remove` | 门禁二（注销） | `(*Runtime).add` 返回的闭包 | 7.42% |
| 第 5 处 `EntryTree.Resolve` | 门禁一（开通） | `Manager.verifyAssembly` | 5.22% |

第 2 处必须改 **cordis 本体**；而第 5 处的修法**完全在 insula 侧**，量级却与第 2 处相当。
`verifyAssembly` 对每个租户解析一次路径，而租户是根的直接子节点，所以每次解析都扫过全部
N 个。`createEntries` 本来就把 `Create` 返回的 `*Entry` 丢掉了，而 `Root().Children()`
与 `Entry.ID()` 都是公开 API，一趟 O(N) 建成 ID→Entry 映射即可（不免费的部分是语义：
攥住的 `*Entry` 是「创建那一刻的树」的断言，「有人背后把它删了」那一路要重新论证）。

**状态仍是 Proposed，但下一步换了。** 原文的建议是「把 ② 的 `Runtime.fibers` 一项做完，
再转 Accepted」。按上面的份额，**先做第 5 处更划算**：不动 cordis、不需要新 ADR、量级相同。
第 2 处仍要修——它是 cordis 的公共缺陷，别的使用者会撞上——但它不再是转 Accepted 的唯一
前置。

验收条件不变：五处退化都有界或被修。现在其中两处有实测份额、有调用者、有已确认的机制。

### 2026-09-30 —— 第 5 处已修

09-29 那次调序（先做第 5 处而不是第 2 处）已经执行完毕。**第 5 处退化的修复落在
insula 侧**，位置 `tenant.(*Manager).verifyAssembly`：原先每租户调一次
`Tree().Resolve`，现在改为每批建一张 `Root().Children()` → `*Entry` 映射后查表。

与 09-29 段末那句建议有一处不同，写下来以免下次读的人以为忘了：

> 那句建议的原话是「`createEntries` 本来就把 `Create` 返回的 `*Entry` 丢掉了……
> 攥住它即可」。实际没有攥那个返回值，而是从 `Root().Children()` 建表。

理由就是这条修法里唯一不免费的那部分：**攥住的 `*Entry` 是「创建那一刻的树」
的断言**。若有人在我们背后摘掉这棵子树（并发 `Ensure` / `Deprovision` 撞在同一短 ID 上），
那个指针照样答得出 `Subgroup() != nil`，于是装配校验**放行**，一个已不存在的租户会被登记
为可用。改用当前根子节点的快照，则「查不到」精确继承旧 `Resolve` 报 `ErrEntryNotFound`
的语义——依然是响亮失败的 `ErrShortAssembly`，不用重新论证。

实测（`GOGC=off`、`1x`、`-count 5`、`-cpu 4`，5 次中位，完整口径见 `BENCHMARK.md` 门禁一）：

| N | 修复前 | 修复后 | 改善 |
| --- | --- | --- | --- |
| 100 | 29 854 | 28 731 | 1.04× |
| 1 000 | 17 143 | 17 088 | 1.00× |
| 10 000 | 27 549 | 19 297 | **1.43×** |

1000 → 10000 的比值 **1.61× → 1.13×**，即总耗时指数 **≈N^1.21 → ≈N^1.05**。配平工作量的
一对剖面（`-benchtime 5x`、N=10000）里，`EntryTree.Resolve` 与 `verifyAssembly` 双双跌到
不足一个采样（修复前 cum 8.61% / 9.36%），腾出的份额被清理路径的 `EntryTree.Remove` 吸收。

有三样东西为这次替换兜底：

1. `TestAssemblyCheckIsEquivalentToResolve`（新建）钉住「快照里的 `*Entry` 就是 `Resolve`
   会给的那个」三个支点：同一指针、单段直接子节点、重复 ID 取配置序第一个。**这条测试守的
   是 cordis 的语义承诺，不是这次改动本身**——它要让 cordis 侧的静默变更先炸在测试里。
2. 既有的 `TestProvisionDetectsSilentlySkippedChildEntry` 继续守住那条唯一的失败路径：
   装配不完整 ⇒ `ErrShortAssembly` ⇒ 回滚。变异验证做过了：把映射的键改坏，tenant 包立刻
   有 4 条以上测试变红，且 warn 明确指向新分支。
3. `allocs/租户`（~628）与 `B/租户`（~40.9 KB）基本未动 —— 前后读数可比的前提成立：
   工作量没变，只有时间变了。

**状态：仍是 Proposed。** 验收条件是「五处退化都有界或被修」，现在第 1、3 处有界，第 5 处
已修，剩下第 2 处（`Runtime.remove` 的 slice splice，注销指数 ≈1.37）与第 4 处
（cordis 事件 `hooksOf`，insula 不用）未修。第 2 处要改 cordis 本体。

下一步：按 09-29 段的排序，第 2 处是剩下的唯一 insula 之外的阻塞项。它现在是**注销**这条
路径上唯一的超线性来源，也是本 ADR 转 Accepted 的前置——建议在 cordis 侧开工时连带把
「`Runtime` 是否应该继续按 `*Component` 键」这个问题一并论证。

### 2026-10-01 —— 第 2 处已修（cordis 侧）

09-30 段末的「下一步」已执行：第 2 处 `Runtime.remove` 的 slice splice 在 cordis 本体里改掉。
位置 `cordis/registry.go` 的 `Runtime`：原先 `fibers []*Fiber` 配线性扫描 + 整尾 `append` 拼接；
现增加一个 `index map[*Fiber]int` 记录每个 fiber 在 slice 中的位置，`add` 写索引、`remove`
用「与末尾交换 + 删索引」实现 O(1) 删除：

```go
func (rt *Runtime) add(f *Fiber) func() {
    if rt.index == nil {
        rt.index = make(map[*Fiber]int, len(rt.fibers)+1)
    }
    rt.index[f] = len(rt.fibers)
    rt.fibers = append(rt.fibers, f)
    return func() { rt.remove(f) }
}

func (rt *Runtime) remove(f *Fiber) {
    i, ok := rt.index[f]
    if !ok {
        return
    }
    delete(rt.index, f)
    last := len(rt.fibers) - 1
    if i != last {
        moved := rt.fibers[last]
        rt.fibers[i] = moved
        rt.index[moved] = i
    }
    rt.fibers[last] = nil
    rt.fibers = rt.fibers[:last]
}
```

**顺序契约未动。** 交换后 `fibers` 不再是插入序，但其唯一读者是 `settled()`（成员/稳定性检查）
与 `Registry.Delete`（无视顺序地注销全部实例），都不依赖次序；`Registry.Runtimes()` 的返回顺序
由独立的 `order []*Runtime` 维护，与 `fibers` 无关。09-29 段担心的「`Registry.Runtimes()` 返回
顺序、依赖通知顺序」因此不受影响。原来挂在这条上的「`Runtime` 是否该继续按 `*Component` 键」之问，
结论是**不必动键**——键只是决定了 slice 长度（按插件聚合全部实例），真正的代价是删除的容器
选型，与键无关。

实测（`GOGC=off`、`1x`、`-count 5`、`-cpu 4`，同机同配方 A/B：把 `registry.go` 暂存即「修复前」，
完整口径见 `BENCHMARK.md` 门禁二）：

| N | 修复前 ns/租户 | 修复后 ns/租户 | 改善 |
| --- | --- | --- | --- |
| 100 | 8 841 | 9 523 | ~1.0×（噪声：N 小，map 常数 ≥ slice 节省） |
| 1 000 | 6 867 | 6 698 | ~1.0×（噪声：此规模 slice 工作占比小） |
| 10 000 | 16 652 | 9 498 | **1.75×** |

修复前 N=1000 → N=10000 的指数约 **0.39**（旧文记的 ≈1.37 来自 `-cpu 1` 受 GC 协助污染的剖面），
修复后降到约 **0.15** —— 注销现在和开通一样平。配平总工作量的剖面里
`cordis.(*Runtime).remove` 由 7.42% 跌到**不足一个采样**。

兜底：cordis 新增 `TestRuntimeRemoveConsistency`（首/中/尾与乱序删除后 `fibers`/`index` 自洽、
重复删除为 no-op、删光归零）与 `TestRuntimeRemoveThroughDispose`（走公开 `f.Dispose()` 路径逐
个注销后再 `Close`，Runtime 必须完全回收）。两者均通过。

**待办（不在本 ADR 范围）：** 此改动在 cordis 工作树，下游消费者须经新 tag 才能拿到。打 cordis
tag 列为仓库 TODO（见 `BENCHMARK` 之外的工作项）。在 `go.work` 生效的开发期，insula 已直接受益。

**状态：仍是 Proposed。** 验收条件「五处退化都有界或被修」中，第 1、3 处有界，第 2、5 处已修，
仅剩第 4 处（cordis 事件 `hooksOf`，insula 不使用）未修——该通路不在平台热路径上，纪律保留在
`BENCHMARK.md` 第 4 处退化里。第 2 处这个「转 Accepted 的最后前置」已消除；是否就此转 Accepted
只取决于第 4 处这条不适用于本平台的项要不要算数。

### 2026-10-01（续）—— 第 2 处经 tag 发货，状态转 Accepted

上一段落下的「待打 cordis tag」已执行完毕，于是 #2 修复正式进入发布图：

- **cordis v0.3.0**（annotated tag，指向 `cad33c5` = #2 O(1) 修复）已推送到 `corecraft-io/cordis`。
- **insula 发布图**：`go.mod` 的 cordis 依赖由 `v0.2.0` 升到 `v0.3.0`，`GOWORK=off GOPROXY=direct GOSUMDB=off go mod tidy` 校验 `go.sum`；发布图下 `go build` / `go vet` / `go test -race ./...` 全绿。
- **insula v0.1.0**（首个 tag，annotated）已推送到 `corecraft-io/insula`，其 `go list -m github.com/corecraft-io/insula@v0.1.0` 经 `GOPROXY=direct` 从 VCS 解析成功。下游消费者现在无需 `go.work` 即可拿到 #2 修复。

**验收条件复核。** 「五处退化都有界或被修」逐项：

| 退化 | 处置 | 状态 |
| --- | --- | --- |
| ① `App.Wait` 全量扫描 | 批量提交，每批至多一次 `Wait`（ADR-0003 量级 0.1–0.25 ms/分片，可接受） | 有界 |
| ② `Runtime.remove` slice splice | 2026-10-01 修于 cordis 本体（位置索引 + swap-with-tail，O(1)），已随 cordis v0.3.0 / insula v0.1.0 发货 | 已修 |
| ③ `Reflect.untrack` slice splice | 2026-09-27 修（倒排索引按隔离域分桶） | 已修 |
| ④ 事件 `hooksOf` | **N/A**：insula 零 cordis 事件总线调用（grep 实证：仅 `caps/caps_bench_test.go:8` 一句注释声明「insula 一行 cordis 的 Emit/On 都没用」，其余 `Emits` 都是 SSE/指标渲染的测试函数名）。该通路的 O(N) 不在平台热路径上，纪律保留于 `BENCHMARK.md` 第 4 处退化 | 不适用 |
| ⑤ `EntryTree.Resolve` O(N²) | 2026-09-30 修于 insula 侧（`Root().Children()` 建快照映射） | 已修 |

五项条件全部满足（#4 以「平台不适用」闭环，而非「留一个未修的尾巴」）。**状态由 Proposed 转 Accepted。** 这也是本 ADR 待办清单的最后一项；其余工作（#1–#3、#5 的修复与基准）早已落地并经 CI/发布图校验。

### 2026-10-01（再续）—— cordis 升到 v0.4.0，验收条件在新依赖上复核

cordis v0.3.0 → **v0.4.0**（5 个提交、+4 159 行）：events/loader/registry 三处向 TS 参考实现对齐、
新增 logger 子系统、`internal/get` `internal/set` `internal/dispatch` 三个扩展点、`Fiber.Update`
与 `OnUpdate` 签名变更、`Plugin.Simplify`、`${env:NAME}` 配置插值。这是一次**语义级**升版，
不是纯增量，因此本 ADR 的验收条件必须在它上面重新过一遍。

**接触面核查（逐项，而不是「编译过了就算」）：**

| 变更 | insula 的接触情况 | 判定 |
| --- | --- | --- |
| `App.Wait()` | v0.3.0 与 v0.4.0 的实现**逐字相同**；新增的 `Tree.Wait()` / `Loader.Wait()` 只是它的转发 | 无需改动，也不要为了「用新 API」而换 |
| `Context.Get` / `Set` | 签名不变；桶为空时直接走 `lookup`（原逻辑重命名），insula 零事件注册，所以 `internal/get` 链永远跳过 | 无影响 |
| `Fiber.Update` / `OnUpdate` | `gateway.Publish` 调 `Update(nil)` 迫使重新求值 check；v0.4.0 里 `restart()` 仍在 waterfall 的 terminal 内 | 语义保持；顺带获得「钩子 panic 转成 error 而非杀掉调度器 goroutine」 |
| `internal/*` 事件与 `ListenOptions.Global` | insula 零监听器 | 无影响（且不订阅即零开销） |
| `${env:NAME}` 插值 | insula 的配置是 Go 结构体，全仓无 `${` | 无影响 |
| `Plugin.Simplify` / `Builtins` | insula 不设置 | 无影响 |
| 旧 `Logger`（三函数）被 `LoggerService` 取代 | insula 从不使用它 | 无影响 |

**同机同配方实测**（`GOGC=off -benchtime 1x -count 5 -cpu 4`，取中位数；v0.3.0 与 v0.4.0 各跑一轮）：

| 基准 | v0.3.0 | v0.4.0 | 变化 |
| --- | --- | --- | --- |
| 开通 ns/租户（N=1000） | 17 206 | 19 607 | +14.0% |
| 注销 ns/租户（N=10 000） | 9 589 | 10 773 | +12.3% |
| `WaitScan` ns/fiber（N=10 000） | 11.9 | 12.5 | +4.4% |
| 域内扇出 ns/订阅方（K=1000） | 633 568 | 712 683 | +12.5% |
| 跨域 notify（R=10 000） | 52 364 | 52 598 | +0.4% |
| **bytes/tenant（N=1000）** | **30 821** | **34 748** | **+12.7%** |

读法：**均匀 +9%~+14% 的常数因子，指数结构不变**——注销的拟合指数 N^0.119 → N^0.123，开通仍近似
常数。上游在自己的 README 里也记了同类代价（churn 78 → 113 ns，1.45×），方向一致。因此
**验收条件「五处退化都有界或被修」继续成立**：没有出现新的斜率，涨的是一个乘数。

一处诚实的旁注：v0.3.0 这次实测量到 30 821 B/租户，而 `BENCHMARK.md` 表格记的是 30 377——
同版本内 1.5% 的波动。所以「+12.7%」这个判断成立的前提是它远大于该波动；而 `BENCHMARK.md`
里的 30 377 → 34 748（+14%）用的是文档原值，与本次实测的 +12.7% 是同一件事的两种算法。

**唯一需要动手的地方**是 v0.4.0 新增的 `LoggerService`：它的默认出口是进程 stderr，而它承载的
正是「入口 apply 失败 / 配置校验失败 / dispose panic / update 钩子出错 / wait 未收敛」这几条
静默失败。insula 在 `newShard` 里把它接到平台自己的 `OnWarn`（`wireCordisLogger`），只转发 Warn
及以上——否则运维面前会有两条互不相干的日志流，而 `wait` 未收敛在 insula 侧正是「这批租户没装
起来」的直接原因。该接线有两个回归测试（单元守形状与级别过滤，集成守每个分片都真接了线），
均已用变异验证过各自只翻红对应的一项。

**经 insula v0.2.0 发货**（2026-10-01，annotated tag 指向 `7028654`）：`go install github.com/corecraft-io/insula/cmd/insula@v0.2.0` 在发布图上构建成功（不经 `go.work`），产出的二进制跑 `demo` 九步全绿、退出 0、stderr 零行。下游消费者现在无需 workspace 即可拿到这次适配。

版本号是 **minor 而不是 patch**：同一批提交删除了两个导出方法（`gateway.Breaker.Reset`、`tools.Registry.Names`），属于破坏性变更，在 Go 的 v0.x 惯例下进 minor 位。

**状态维持 Accepted。**

## 相关

- [ADR-0001](0001-cordis-is-the-control-plane.md) —— 本条的代价来源。
- [ADR-0002](0002-app-shard-pool.md) —— 缓解手段。
- `BENCHMARK.md` —— 四道门禁、五处退化的现状、以及取数纪律（含一次把噪声误判成回归的教训）。
- `AGENTS.md` —— 「索引的键必须与 store 同构」这条不变量的操作说明。
