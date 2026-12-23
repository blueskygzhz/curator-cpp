# curator-cpp

NVIDIA NeMo Curator 文本清洗阶段的严格 C++11 重实现，通过与上游 Python 实现的
差分 parity 测试证明行为一致。

上游对照版本：`/data/workspace/QQMail/Curator`（`nemo_curator/stages/text`）。

## 构建与测试

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build
```

四个测试：

| 测试 | 内容 |
| --- | --- |
| `curator.pipeline` | 管道/读写/去重等 C++ 单元测试（`curator-tests`） |
| `curator.cli` | CLI 端到端测试（`tests/cli_test.cmake`） |
| `curator.score_filter` | 过滤器单元测试（`curator-score-filter-tests`） |
| `curator.score_filter_parity` | 与上游 Python 的差分 parity（需 python3 + pandas，缺失时跳过） |

parity 测试手动运行（可多 seed）：

```sh
PYTHONHASHSEED=42 python3 tests/score_filter_parity.py \
    ./build/curator-cpp ./build/curator-score-filter-tests
```

## 在 Ray 上运行（Ray 只做调度）

作业路径全部是 C++，运行时不需要 Python：

- `src/ray_job.cc` → `build2/curator-ray`：经 Ray Dashboard 的 Job Submission REST API 提交作业（见下文）。
- `src/ray_api/curator_ray_exec.cc` → `curator-ray-exec`（作业入口，Ray C++ API，需 C++17，构建于 `build-rayapi`）：
  - `src/backends/job_partition.cc` 复刻 `FilePartitioningStage` 分组语义（`files_per_partition`
    按路径序顺序切分 / `blocksize` 按大小贪心打包，字节串与报错文案同上游 `parse_bytes`；
    默认一文件一分区，512MB 防护）；
  - 每个分区提交一个 `RunPartition` Ray task（`src/ray_api/partition_task.cc`，位于
    `libcurator-ray-worker.so`），task 内 fork/exec curator-cpp（不经 shell），输出
    `part-NNNNN.jsonl`。一组文件一次 curator-cpp 调用 = 一个 batch，与上游 `JsonlReaderStage`
    批边界一致；环境变量为 worker 环境被 `env_vars` 覆盖后的结果（与 `executor.py` 一致）。
- executor 配置的深合并与 env_vars 覆盖告警由 `curator-ray` 在提交前完成（`backends/utils.cc`）。

直接运行入口（集群地址取自 `RAY_ADDRESS`，或 `--ray-address host:port`）：

```sh
RAY_AUTH_MODE=token RAY_AUTH_TOKEN=$(cat ~/.ray/auth_token) ./build-rayapi/curator-ray-exec \
    --curator-cpp ./build2/curator-cpp \
    --input-dir /data/in --output-dir /data/out \
    --files-per-partition 8 --verbose \
    -- score-filter --filter word-count --min 5 --max 200 --score-field wc_score
```

`--` 之后是 curator-cpp pipeline 命令（不要传 `--input`，由入口按分区注入）。
失败分区列出在 stderr 并以非零码退出。

已验证（ray 2.60.1 测试集群，4 个文件各 3000 行）：`files_per_partition=1`、
`--blocksize 300KB`、`--blocksize 2MB` 三种分组的每个输出，与 curator-cpp CLI 按同样分区
切分的结果逐字节一致；分区列表（`--verbose` 输出）与 Python 参考实现逐项一致。

### C++ 入口直接提交 Ray（curator-ray）

`build2/curator-ray`（C++11，POSIX socket 手写 HTTP，零外部依赖）是生产入口：
不经过 Python driver，直接调用 Ray Dashboard 的 Job Submission REST API 提交
pipeline。作业入口是 `curator-ray-exec`（C++17，libray_api，构建于 `build-rayapi`），
经 `--ray-exec` 指定，缺省为与 `curator-ray` 同目录下的 `curator-ray-exec`；
`libcurator-ray-worker.so` 须与其同目录。

```sh
ray start --head   # 集群侧（需 token 鉴权，见 ray get-auth-token --generate）

./build2/curator-ray --dashboard http://<head>:8265 \
    --input-dir /data/in --output-dir /data/out \
    --files-per-partition 8 --curator-cpp ./build/curator-cpp \
    --ray-exec ./build-rayapi/curator-ray-exec \
    -- score-filter --filter word-count --min 5 --max 200 --score-field wc_score
```

三种工件分发模式（`--mode`）：

| 模式 | 语义 | 适用 |
| --- | --- | --- |
| `local`（默认） | entrypoint 用绝对路径，无打包 | driver 与集群共享文件系统 |
| `upload` | staging（curator-cpp、curator-ray-exec、libcurator-ray-worker.so）打包为 working_dir，经 Dashboard 上传 GCS；包名与 Ray 的 `get_uri_for_directory` 一致 | 集群节点无预部署工件 |
| `remote` | `--working-dir-uri gcs://...` 指向预上传工件 | 工件走对象存储/CI 发布 |

token 鉴权（Ray >= 2.59）：`--token` / `--token-file`（默认
`~/.ray/auth_token`）。job 状态轮询、失败时自动拉取日志尾部；exit code 与
job 结果一致。

已验证（ray 2.60.1 测试集群，4 个文件各 3000 行，`files_per_partition=1`）：
local、upload、remote 三种模式的作业均 SUCCEEDED，四个输出文件与 CLI 参考逐字节一致。

### Task 级直连：curator-ray-api（Ray C++ API）

`src/ray_api/` 提供基于 Ray C++ API（libray_api）的 task 级驱动：driver 按分区
`ray::Task(ProcessPartition)` 提交，每个 Ray worker 加载 `libcurator-ray-worker.so`
（经 `code_search_path`），task 内 fork/exec curator-cpp 跑一个分区（一分区一批次，
与 FilePartitioningStage 语义一致）。

```sh
cmake -S src/ray_api -B build-rayapi -DCMAKE_CXX_COMPILER=g++-12 \
    && cmake --build build-rayapi
ray start --head --port 6379
./build-rayapi/curator-ray-api --ray-address <head>:6379 \
    --input-dir /data/in --output-dir /data/out \
    --files-per-partition 8 --curator-cpp ./build/curator-cpp \
    -- score-filter --filter word-count --min 5 --max 200 --score-field wc
```

两点必须知道：

1. **libray_api 头文件写死 C++17**（`std::string_view`），C++11/C++14 均无法编译；
   故仅这两个 target 用 C++17（独立子项目或主编译器 ≥ gcc 7 时自动纳入主构建），
   库本体保持 C++11。
2. **运行时验证范围**：本仓库在 ray 2.60.1 测试集群上以显式地址（`host:port`）调用
   `ray::Init` 正常，`curator-ray-exec` 与 `curator-ray-api` 均已在其上完成作业。进程内
   local mode（不给地址）未在本次验证。生产环境也可继续使用 `curator-ray`（REST Job API，
   上一节）作为提交入口。

### curator-ray-api 执行器：默认 loop

`curator-ray-api` 用 `--executor` 选择执行器：

| 选项 | 含义 |
| --- | --- |
| 不给（默认）/ `--executor loop` | 默认执行器。C++ 移植的 cosmos-xenna 调度（`run_pipeline` 的 loop，`src/backends/ray.cc` 的 `run_pipeline_loop`）：调度器按集群 CPU 数决定各阶段的 actor 数并自动扩缩，STREAMING 与 BATCH 两种 `execution_mode` 都走这条路径。`loop` 是默认值的显式写法，保留为兼容别名。 |
| `--executor pools` | 旧路径（`kStageActorPools`）：每个阶段一个固定大小的 actor pool，由 driver 按 STREAMING/BATCH 顺序投喂数据。只在显式指定时使用，代码未改动，可用于对照与回归。 |

**集群节点（loop：真实节点，默认）**：loop 的调度节点就是集群的真实 Ray 节点。C++ Ray API 没有资源查询接口，因此驱动读取 dashboard 的 `GET /nodes?view=summary`，对每个 `raylet.state` 为 `ALIVE` 的节点取：

- 节点名：`raylet.nodeId`。分配器的节点 id 即 Ray 节点 id，actor 据此钉住（见下）。
- IP：`raylet.nodeManagerAddress`，缺省时取顶层 `ip`；两者都没有则报错（钉住需要 IP）。
- CPU / GPU：`raylet.resourcesTotal.CPU` / `GPU`（缺省 0）。节点的 CPU 数按 `cpu_allocation_percentage` 截为整数（与上游 `make_cluster_resources_for_ray_cluster` 相同）。
- GPU 索引：顶层 `gpus` 列表的 `index`，排序后取前 `GPU` 个（与上游 `_get_gpus` 按 Ray 的 GPU 数截取一致）。没有 `gpus` 列表时按 `0..n-1` 假定（未读取）。列表少于 GPU 数则报错。
- `node_count` 取存活节点数，`num_workers_per_node` 按它展开，因此多节点集群上 pool 会比旧版（固定为 1 节点）大，与上游一致。
- 启动时在 stderr 输出 `curator-ray-api: scheduling on N live node(s): X CPUs, Y GPUs`；`--verbose` 逐节点输出。

- dashboard 地址默认为 `http://<--ray-address 的 host>:8265`；未给 `--ray-address` 时取环境变量 `RAY_ADDRESS`。两者都没有时（进程内 local mode 无集群地址）无法推导，须给 `--dashboard`，或改用虚拟节点（`--cluster-cpus`，见下）。`--dashboard URL` 可覆盖（仅用于这次读取，只接受 `http://`）。
- 注意：dashboard 默认只监听 `--webui` 所指地址（`ray start --head` 默认为 `127.0.0.1`），此时需用 `--dashboard http://127.0.0.1:8265`，或让 dashboard 监听可达的地址。
- 鉴权：依次取 `RAY_AUTH_TOKEN`、`RAY_AUTH_TOKEN_PATH` 指向的文件、`~/.ray/auth_token`，以 `x-ray-authorization: Bearer <token>` 发送。
- 读取失败（连接不上、鉴权被拒、非 200、无存活节点、响应无法解析、节点缺 IP）一律报错并以退出码 2 结束，不会静默退回其他值。

**虚拟节点（显式给出时）**：`--num-nodes N`、`--cluster-cpus X` 或 `--cluster-gpus Y` 任一给出，即选择虚拟切分（与旧版语义相同）：N 个虚拟节点 `node-0..n-1`（默认 1）平分 X（未给则由 dashboard 读取总数）和 Y，不钉 actor，Ray 自行放置。`--num-nodes` 不与真实节点数比对。`--cluster-cpus` 作为总量覆盖仍可用于 CPU 阶段。含 GPU 阶段时虚拟节点在启动前报错（退出码 2），因为其 GPU 索引无法对应到 Ray 放置的节点：请去掉这些选项以读取真实节点，或使用 `--executor pools`。`--cluster-cpus N` 且不给 `--ray-address` 的 local mode 只能走这条路径。

**节点钉住（`node:<ip>` 资源）**：C++ Ray API 没有节点亲和性接口（`ray::ActorCreator` 只有 `SetResource`、`SetPlacementGroup`、`SetRuntimeEnv`），但 Ray 为每个节点提供资源 `node:<ip>`（值 1.0，`ray/_private/resource_and_label_spec.py` 249 行）。loop 的每个 actor 以 `SetResource("node:<ip>", 0.001)` 创建，只能调度到其分配节点（实现：`src/ray_api/ray_actor_runtime.cc` 的 `spawn`，pin 的查找：`src/ray_api/cluster_cpus.cc` 的 `node_pin_for`）。替换死亡的 actor 时同样钉在原节点。分配的节点不是 Ray 节点时报错，不静默放置。

- 与上游等价：硬性钉住，对应上游 `NodeAffinitySchedulingStrategy(node_id=allocation.node, soft=False)`（`actor_pool.py` 716-727 行）；actor 不会迁到其他节点。
- 与上游不等价：（1）上游以 GCS 节点亲和调度，这里借助节点资源实现，依赖 `node:<ip>` 与 raylet 地址一致（取自 `nodeManagerAddress`）；（2）节点不可用时的行为未在集群上验证（上游 soft=False 的失败方式这里未复现）；（3）`num_cpus` 仍按 CPU 资源计（见 `ray_actor_runtime.h`）；（4）只有 loop 路径钉住，`--executor pools` 没有改动；（5）虚拟节点不钉（见上）。

**GPU 对齐**：loop 为 GPU 阶段分配 GPU（与上游一致），每个 actor 的 `CUDA_VISIBLE_DEVICES` 取自其分配的 GPU 索引（`loop_pool.cc` 的 `get_gpu_index`），这些索引是该 actor 所钉节点的 GPU 索引（dashboard 的 GPU 列表）。GPU 阶段的 actor 与 CPU actor 一样钉在其分配节点上，不再有临时拒绝。仍未对齐的点：

- GPU 索引来自 dashboard 顶层 `gpus` 列表（reporter 报告的物理 GPU），不是上游的 pynvml 结果（上游按节点的 `CUDA_VISIBLE_DEVICES` 过滤、并使用 GPU UUID）。若节点的 `CUDA_VISIBLE_DEVICES` 选择了部分 GPU，索引与 Ray 的 GPU 资源可能不对应（未验证）。没有 `gpus` 列表时假定 `0..n-1`（未读取）。
- GPU 型号与 UUID 不读取：节点的 GPU 以随机 UUID 建模（`scheduling::Uuid::new_v4()`），dashboard 的 GPU 名称与 UUID 未用于调度。
- SPMD 阶段见下一节。
- 尚无在 GPU 集群上的运行验证：`tools/acceptance/check.py` 的 `gpu.loop` 仍为 OPEN。

**阶段资源配置键**：每个阶段的 JSON 配置都可以声明 `cpus`（默认 1）、`gpus`、`gpu_memory_gb`（与 `gpus` 互斥）和 `is_spmd`（布尔，默认 false）。这些键由 `resources_from_config`（`src/stages/base.cc`）统一解析，与上游 cosmos-xenna `Resources` 的字段名一致；`is_spmd` 是 cosmos-xenna 的字段（NeMo Curator 自己的 `Resources` 没有它，其适配器只传 cpus 与 gpus）。`is_spmd: true` 时 `gpus` 必须为不小于 1 的整数，否则在配置阶段报错，报错文案与上游 `to_worker_shape` 的 `Invalid shape` 一致。以前 `TextLengthFilter` 与 `ExactDuplicates` 接受 `cpus`/`gpus` 却不应用，现已修正。

**SPMD 阶段（loop）：支持范围与未验证点**：阶段的 `resources.is_spmd` 为真时走 SPMD 路径。代码与单元检查（`curator.cosmos_xenna_spmd_loop`、`curator.rendezvous_port`、`curator.stage_registry`）覆盖的范围：

- 形状：`loop_pool.cc` 的 `stage_pool_params` 把 `is_spmd` 写入 PoolParams（上游 `actor_pool.py` 473 行）。
- 每个 worker group 按 GPU 切分，每 GPU 一个 actor：rank 为切分序号，world size 为切分数，local rank 为该 GPU 的索引（`actor_pool.cc` 的 `add_spmd_worker_group` 与 `create_actor_for_worker_group`，上游 779-805、659-740 行）。
- rendezvous：每组在第一个分配节点上选端口（`RayActorRuntime::pick_rendezvous`，远程函数 `PickRendezvousPort`，`src/ray_api/ray_worker.cc`；与上游 368-391 行一致，100 次取样，全部被占用则报错）。地址为该节点的 IP（驱动读取的节点列表）。一次运行内的所有 pool 共享一个端口注册表（上游 `streaming.py` 603 行、`batch.py` 95 行）。
- 环境变量：`RANK`、`WORLD_SIZE`、`LOCAL_RANK`、`MASTER_ADDR`、`MASTER_PORT`，键名与顺序同上游 `to_env_var_dict()`。不设置 `CUDA_VISIBLE_DEVICES`（上游 673 行）。每个 SPMD actor 请求 1 个 GPU，并钉在其切分的节点上（`node:<ip>`）。
- 只在真实节点上运行：虚拟节点（`--num-nodes`、`--cluster-cpus` 或 `--cluster-gpus`）启动前以退出码 2 拒绝（与 GPU 阶段相同的规则）。`--executor pools` 拒绝 SPMD 阶段（旧路径没有 rendezvous 与 rank）。

未验证的点（代码对齐，没有在集群或 GPU 上运行）：

- `PickRendezvousPort` 远程函数与它的 `node:<ip>` 钉住没有在集群上运行。端口由节点 OS 的临时绑定给出，与上游 portpicker 一样，在关闭套接字到 actor 绑定之间存在被占用的竞争。pick 任务按 Ray 默认占 1 CPU（C++ API 不能请求 0）；若节点的 CPU 全被 actor 占用，pick 会等待。上游 actor 为 `num_cpus=0`，这里的 actor 占用其阶段的 CPU，因此这一点与上游不等价。
- SPMD 上的工作窃取与 actor 重启未覆盖：上游对 SPMD 禁用长生命周期重启（`actor_pool.py` 988-989 行，已移植，有单元检查），工作窃取路径没有在 SPMD 组上测试。
- `--actor-death retry` 在 SPMD 组上的行为未验证（替换 actor 的 rank 与 rendezvous 未验证）。
- 没有阶段声明 `is_spmd`：C++ 阶段的 `resources()` 可以返回它，驱动与 NeMo Curator 的 adapter（`upstream/nemo_curator/backends/xenna/adapter.py` 只传 cpus 与 gpus）都不设置。因此 SPMD 目前只能由 C++ 阶段触发。
- barrier 阶段的 SPMD 组未覆盖。
- vLLM 等上层 SPMD 框架未测试。本实现只提供环境变量与 rendezvous，不启动 torchrun 类的进程。
- CUDA 可见性：驱动为 job 设置 `RAY_EXPERIMENTAL_NOSET_CUDA_VISIBLE_DEVICES=1`，因此 Ray 不为 SPMD actor 设置 `CUDA_VISIBLE_DEVICES`，每个 actor 看到其节点的全部 GPU，与上游（torchrun 行为）相同。这一点没有在 GPU 硬件上验证。

**actor 死亡（`--actor-death`，默认 `fail`，与上游一致）**：loop 中某个阶段的 actor 在调用中途死亡（被 kill、OOM 等）时：

- **默认 `fail`（与上游一致）**：上游的 `_process_completed_task`（cosmos-xenna `ray_utils/actor_pool.py` 1422-1460 行）直接 `ray.get` 结果，没有 try/except；`RayActorError` 穿过 `update()`（`pipelines/private/streaming.py` 674 行）使流水线失败。上游也没有 `max_restarts` / `max_task_retries`，因此调用中途没有任何恢复。驱动的行为相同：以退出码 2 结束，错误信息包含阶段名与 actor 标识，例如 `Stage 00 - ScoreFilter: actor Stage 00 - ScoreFilter-1 died during process_data (RayActorError); the upstream pipeline fails here`。不写输出，不重投递，不静默丢弃；stall 超时（`--stall-timeout-s`）同样使运行失败。
- **`--actor-death retry`（非上游选项）**：死亡 actor 上的调用被重新提交到替换 actor（同一 worker id，新的 generation），每个调用最多重试 2 次，之后失败。开启时驱动打印 `non-upstream: retry on actor death`。**代价是整队列重投递**：死亡 actor 上在途的全部调用（一个 task 的所有 chunk，可能有上万次调用）都在替换 actor 上重新计算，替换 actor 重新执行 setup，日志中每次重投递打印一行 `batch lost its actor`。仅对 `--executor loop` 有效，与 `--executor pools` 同用时以退出码 2 拒绝。

实现位置：`src/ray_api/ray_actor_runtime.cc` 的 `lose_call`（fail 在此抛出，retry 在此重投递，`kMaxCallRetries` 为重试上限），策略枚举 `ActorDeathPolicy`（`include/curator/backends/ray.h`）。

```sh
# 默认 loop：真实节点从 dashboard 读取，每个 actor 钉在其分配节点上
./build-rayapi/curator-ray-api --ray-address <head>:6379 \
    --input-dir /data/in --output-dir /data/out --pipeline pipeline.json

# 虚拟节点：32 CPU 平分到 1 个虚拟节点，不钉 actor（不访问节点列表，CPU 总数显式给出）
./build-rayapi/curator-ray-api --ray-address <head>:6379 --cluster-cpus 32 \
    --input-dir /data/in --output-dir /data/out --pipeline pipeline.json

# 非上游：stage actor 死亡后重投递（代价见上）
./build-rayapi/curator-ray-api --ray-address <head>:6379 --actor-death retry \
    --input-dir /data/in --output-dir /data/out --pipeline pipeline.json

# GPU 阶段：显式选择旧路径
./build-rayapi/curator-ray-api --ray-address <head>:6379 --executor pools --cluster-gpus 1 \
    --input-dir /data/in --output-dir /data/out --pipeline pipeline-gpu.json
```

集群门：`tools/acceptance/check.py --cluster HOST:PORT` 的 `cluster.actor_death.fail`（默认：杀 actor 后驱动非零退出并报告阶段与 actor）与 `cluster.actor_death.retry`（显式 `retry`：杀 actor 后退出 0，输出与 CLI 逐字节一致）。

### serving 模式（目录即队列）

上游 cosmos-xenna 的 SERVING 模式（`ExecutionMode.SERVING`，`streaming.py` 第 697-709、723-727、799-801 行）
从进程内的 `ServingQueues`（`specs.py` 第 463-469 行）取输入、把结果放进 sink。`multiprocessing.Queue` 是
Python 进程内对象，C++ 驱动无法等价复刻，因此驱动用**两个目录**代替这两个队列：

| 上游 | 驱动 |
| --- | --- |
| `source.get(block=False)`（空则跳过） | 输入目录中的 `*.jsonl` 文件，按文件名顺序；处理中再次列目录，后到的文件由后续轮次取走 |
| `source` 收到 `None`（终止信号） | 输入目录中的 `STOP` 文件 |
| `sink.put(ray.get(ref), block=True)` | 输出目录中同名的 `*.jsonl` 文件（每个输入一个），先写临时文件再改名 |

启用方式（二选一，同一个键）：`--execution-mode serving`，或执行器配置里的 `"execution_mode": "serving"`。
（`batch` / `streaming` 也用同一个键。）serving 只在默认 loop 执行器上运行；`--executor pools` 和
`--files-per-partition` / `--blocksize` 不适用。

```sh
./build-rayapi/curator-ray-api --ray-address <head>:6379 --execution-mode serving \
    --input-dir /data/queue --output-dir /data/results --pipeline pipeline.json
# 生产方（另一个进程）：每个输入先写成非 .jsonl 的临时名，完成后改名为 *.jsonl；全部完成后再写 STOP
```

与上游的语义差异（有意的，由"目录即队列"带来）：

- **输入与结果的形态**：上游的队列传递 Python 对象（任务引用）；这里的输入是一个 JSONL 文件，结果是
  一个 JSONL 文件。一个输入文件是一次 `process_data` 调用（每阶段一次，不按 `batch_size` 切分）。
- **没有结果的输入**：所有记录都被丢弃的输入不产生结果文件（上游的 sink 也收不到它）。
- **STOP 的时机**：上游收到 `None` 立即结束循环，不等待已取走的输入。驱动保留这一点，但不会丢弃已取走的输入：
  STOP 只有在循环静止（输入队列、阶段队列、池都为空，即已取走的输入全部处理完）之后才生效。这是对上游的
  补充，代价是 STOP 之后的结束要等在途输入完成。
- **顺序与可见性**：上游的 sink 按完成顺序写入；这里每个输入一个结果文件，按输入文件名排序后拼接，
  与对全部输入一次性运行 CLI 的结果逐字节一致（集群验证见 `tools/acceptance/check.py` 的 `cluster.serving`）。
  生产方必须用改名完成输入（文件可能正在写入时已被列出），并在需要结果时等待对应的输出文件。
- **并发与背压**：上游的 `block=True` 放入 sink 会阻塞循环；这里是文件写入，不做背压。输入目录不会被删除或
  移动，每个文件在一次运行中只投放一次。
- **无限运行**：SERVING 没有输入耗尽的结束条件；没有 STOP 时驱动一直运行，直到被外部停止。

### checkpoint / 续跑（`--checkpoint-path`）

对齐上游 `Pipeline.run(checkpoint_path=...)` 的续跑机制（文件/JSON 兼容层，不引入 lmdb）：

- 每个输入分区是一个 **source 分区**，id 为 `get_deterministic_hash(排序后的文件路径)`（上游 `FileGroupTask.get_deterministic_id`）；记录在
  `<checkpoint_path>/.nemo_curator_metadata/<hostname>-<pid>.json`（`{"completed_sources": [...]}`），启动时取该目录所有 `*.json` 的并集。
- 重跑时已完成的分区在运行前跳过，只运行未完成的分区；全部已完成时报错 `No tasks to process, can't continue`（与上游执行器一致）。
- 阶段可通过 `is_resumable=false` 拒绝 checkpoint 运行（错误信息同上游 `Pipeline.run`）。`ExactDuplicates`（去重，跨所有分区汇合）设为不可续跑，与上游去重 shuffle 阶段一致，带 `--checkpoint-path` 运行会直接报错。
- 成功运行且 `SLURM_ARRAY_*` 启用时，写入 `run.json` 与 completion manifest（`.nemo_curator_metadata/.slurm_array_completion/`，格式逐字节同上游）；存在 `FailedTask` manifest 时不标记完成。
- failed-task 标记目录按上游命名（`.failed_tasks/local_attempt_<uuid>` 或 Slurm `slurm_job_<id>/array_task_<n>/restart_<n>/shard_<n>`）。

```sh
./build-rayapi/curator-ray-api --input-dir /data/in --output-dir /data/out \
    --pipeline pipeline.json --checkpoint-path /data/ckpt --cluster-cpus 8
```

分区的输出与完成记录：每个分区的最终输出先写入 `<output_dir>/.parts/<source_id>.jsonl`（原子写入），写完后才把该分区记入 checkpoint 的 `completed_sources`。流式（STREAMING）执行时，每个分区（即一个批次）的样本全部离开流水线后即在该轮结束时按分区回调记录（不等整次运行结束），因此中途崩溃时已完成的分区保留、未完成的分区重跑。`<output_dir>/part-00000.jsonl` 是全部分区 `.parts` 文件按输入顺序的拼接，续跑时仍包含之前完成的分区的结果。若某个分区已记为完成但其 `.parts` 文件缺失，驱动以退出码 2 报错，要求恢复该文件或从 checkpoint 中移除该分区。

已知差异：上游按 Task 的 source 计数器（`+1` source / `-1` sink，支持 fan-out、None/FailedTask 等）逐批持久化；这里以输入分区为 source 粒度。BATCH 执行模式（阶段依次运行）没有流内回调，分区的完成记录只在整次运行结束后统一写入，因此 BATCH 下中途崩溃时没有分区被记为完成，全部分区重做。阶段若在某批上失败，该分区不记为完成并在运行结束时报告，保持待处理。checkpoint 文件使用 JSON 而非 upstream 的每 writer LMDB `.mdb`，两者不能互读。

- **pools 执行器**：`--executor pools` 同样支持 `--checkpoint-path`。与 loop 相同，每个分区先写 `.parts/<source_id>.jsonl` 再记为完成；阶段输出按分区追踪，全部子批次结束（含全部记录被过滤的分区）才回调完成。
- **loop 的 `batch_size` 语义**：`batch_size` 是每次 stage 调用取的上游**任务样本数**（与上游 `stage_batch_size` 一致），不是记录数。一次调用取多个样本时，每个输入任务分别执行 `process_data`（对齐上游默认 `process_batch` 的 1:1 语义），每个输出保留自己输入的 key 与 source 归属，不会合并成一个批次或归到第一个分区。C++ Ray API 的调用参数是定长的，单个调用最多 16 个输入引用（`kMaxBatchArity`）。

## 功能覆盖

### 过滤器（对齐上游 28/35 个 `DocumentFilter`）

| CLI 名 | 上游类 | 说明 |
| --- | --- | --- |
| `word-count` | `WordCountFilter` | 词数区间 |
| `long-word` | `LongWordFilter` | 最长词长度 |
| `mean-word-length` | `MeanWordLengthFilter` | 平均词长 |
| `non-alpha-numeric` | `NonAlphaNumericFilter` | 非字母数字字符占比 |
| `numbers` | `NumbersFilter` | 数字占比 |
| `white-space` | `WhiteSpaceFilter` | 空白占比 |
| `parentheses` | `ParenthesesFilter` | 括号占比 |
| `urls` | `UrlsFilter` | URL 占比 |
| `pornographic-urls` | `PornographicUrlsFilter` | 色情 URL（复刻 `regex_url.findall`） |
| `punctuation` | `PunctuationFilter` | 标点占比 |
| `repeated-lines` | `RepeatedLinesFilter` | 重复行占比 |
| `repeated-paragraphs` | `RepeatedParagraphsFilter` | 重复段落占比 |
| `repeated-lines-by-char` | `RepeatedLinesByCharFilter` | 重复行（按字符） |
| `repeated-paragraphs-by-char` | `RepeatedParagraphsByCharFilter` | 重复段落（按字符） |
| `repeating-top-ngrams` | `RepeatingTopNGramsFilter` | 高频 n-gram 重复 |
| `repeating-duplicate-ngrams` | `RepeatingDuplicateNGramsFilter` | 重复 n-gram |
| `symbols-to-words` | `SymbolsToWordsFilter` | 符号/词比（`--lang`） |
| `boilerplate` | `BoilerPlateStringFilter` | 样板字符串 |
| `words-with-alphabets` | `WordsWithoutAlphabetsFilter` | 含字母表字符的词占比（`--lang`） |
| `common-english-words` | `CommonEnglishWordsFilter` | 常见英文词占比 |
| `ellipsis` | `EllipsisFilter` | 省略号占比 |
| `bullets` | `BulletsFilter` | 项目符号行占比 |
| `alpha-filter` | `AlphaFilter` | 字母词占比 |
| `num-lines` | `NumberOfLinesOfCodeFilter` | 代码行数（`--lang`，`--extension`） |
| `xml-header` | `XMLHeaderFilter` | XML 头 |
| `substring` | `SubstringFilter` | 子串匹配（`--substring`/`--position prefix\|suffix\|any`） |
| `histogram` | `HistogramFilter` | 直方图字符占比（`--lang`、`--threshold`、`--cache-dir`、`--threshold-char`） |
| `per-extension` | `PerExtensionFilter` | 按扩展名过滤（`--extension`/`--no-extension`、`--metadata-file`） |

### 修改器

| CLI 名 | 上游类 | 说明 |
| --- | --- | --- |
| `line-remover` | `LineRemover` | 删除匹配行（`--pattern`，可多次） |
| `quotation-remover` | `QuotationRemover` | 删除引号 |
| `url-remover` | `UrlRemover` | 删除 URL |
| `markdown-remover` | `MarkdownRemover` | 删除 Markdown 标记 |
| `newline-normalizer` | `NewlineNormalizerModifier` | 换行规范化 |
| `slicer` | `Slicer` | 切片（`--left-index/--left-text`、`--right-index/--right-text`、边界包含选项、`--strip`） |
| `fasttext-label` | `FastTextLabelModifier` | 加 fastText 标签（`--label`） |
| `boilerplate-string` | `BoilerPlateStringModifier` | 删除页眉/页脚样板段落（privacy policy、terms of use、lorem ipsum 等） |

### 显式拒绝（依赖上游第三方运行时，exit 2）

以下过滤器/修改器在 CLI 中**已知但不可用**，报
`requires the upstream X dependency and is not available in the C++ port`（exit code 2），
而非 unknown-filter：

| CLI 名 | 上游类 | 缺失依赖 |
| --- | --- | --- |
| `python-comment-ratio` | `PythonCommentToCodeFilter` | CPython tokenize/ast（解释器级行为，无法 C++11 严格对齐） |
| `comment-ratio` | `GeneralCommentToCodeFilter` | comment_parser |
| `html-boilerplate` | `HTMLBoilerplateFilter` | BeautifulSoup |
| `tokenizer-fertility` | `TokenizerFertilityFilter` | sentencepiece |
| `token-count` | `TokenCountFilter` | transformers |
| `fasttext-quality` | `FastTextQualityFilter` | fasttext |
| `fasttext-lang-id` | `FastTextLangId` | fasttext |
| `unicode-reformatter` | `UnicodeReformatter` | ftfy |

## 模块覆盖（backends / eval / tasks）

上游 `nemo_curator` 包中 `stages/text` 之外的模块按可移植性分类：

| 模块 | 状态 | 说明 |
| --- | --- | --- |
| `tasks/interleaved.py` source_ref | 已移植 | `build_source_ref`/`parse_source_ref`（`include/curator/tasks.h`），Python `json.dumps(ensure_ascii=True)` 格式逐字节对齐 |
| `tasks/video.py` 纯逻辑 | 已移植 | `Clip.duration`、`ClipStats.combine`、`Video.fraction/weight/has_metadata/is_10_bit_color/input_path`；ffmpeg 元数据提取显式拒绝；parity 覆盖 combine/fraction/weight/has_metadata（含 framerate=0.0 假值、weight int 0 vs float、duration 缺失报错） |
| `tasks/*` 容器层 | 不移植 | `DocumentBatch`/`ImageBatch` 等是 pandas/PyArrow 数据框封装，C++ 端口以自有 `DocumentBatch`（JSONL 结构）对应 |
| `tasks/sentinels.py`、`tasks/utils.py` | 不移植 | 分布式执行框架（Ray executor / resumability）内部构件，无对应执行框架 |
| `eval/llm_judge/workflow.py` `_keep_judge_score` | 已移植 | `keep_judge_score` + `FilterOperator`（`include/curator/llm_judge.h`），复刻 Python 比较语义（bool/int/float 互比、混合类型 TypeError→False、`in` 的容器/子串/键查找规则） |
| `eval/llm_judge` 其余 | 不移植 | 需要 data_designer、Dynamo/vLLM 推理服务和 Ray Data 执行器 |
| `utils/hash_utils.py` | 已移植 | `get_deterministic_hash`（SHA-256 实现，`include/curator/utils.h`） |
| `utils/grouping.py` | 已移植 | `split_by_chunk_size` / `split_into_n_chunks` / `pairwise` |
| `utils/file_utils.py` 纯字符串逻辑 | 已移植 | `get_default_file_extensions`、`filter_files_by_extension`、`infer_dataset_name_from_path`、`parse_bytes_string_to_int`（dask parse_bytes）；`split_protocol` 移植 fsspec 常见 scheme 子集 |
| `utils/*` 其余 | 不移植 | fsspec 文件系统操作、tar/存储/重试等 I/O 工具 |
| `stages/deduplication/fuzzy/*`、`stages/math/*` | 不移植 | 依赖 cuDF/numpy GPU 管线（MinHash、connected components）或 transformers 分词 |
| `models/*`、`core/*`、`metrics/*`、`pipeline/*`、`config/*` | 不移植 | 模型推理封装（vLLM/torch）、推理服务、Prometheus 监控、执行框架、YAML 运行配置 |
| `backends/base.py` 纯逻辑 | 已移植 | `BaseStageAdapter` 的 `_post_process_task_ids`（确定性 task_id 派生）与 `_apply_resumability_counters`（opt-in resumability 计数），`NodeInfo`/`WorkerMetadata`/`BaseExecutor` 接口（`include/curator/backends/base.h`）；`process_batch` 编排（StageTimer、`record_failed_tasks`、perf 统计）属执行框架，不移植 |
| `backends/utils.py` 纯逻辑 | 已移植 | `merge_executor_configs`（递归深合并，JSON 对象以 raw-fragment map 表示）、`warn_on_env_var_override`/`overridden_env_vars`、`RayStageSpecKeys` 常量、`get_configured_actor_pool_sizing_keys`、`validate_num_workers_per_node`、`get_num_workers_for_nodes`、`ProcessingStage._validate_worker_sizing`（自由函数形式）（`include/curator/backends/utils.h`）；依赖 Ray 资源查询的函数不移植 |
| `backends/slurm_array.py` 纯逻辑 | 已移植 | `SlurmArrayConfig.from_env`（`_get_int_env_var` 复刻 Python `int()`：PEP 515 下划线、空白、符号）、`resolve_slurm_array_config`（校验 + 越界告警文本）、`configure_slurm_array_source_filtering`、`is_slurm_array_driver_process`、`slurm_array_shard_for_task`、`filter_slurm_array_source_tasks`、`format_slurm_array_indices`、`SlurmArrayRetryPlan`/`SlurmArrayRetrySubmission`/`build_slurm_array_retry_submissions`（`include/curator/backends/slurm_array.h`） |
| `backends/slurm_array.py` completion manifest I/O | 已移植 | `build_slurm_array_completion_manifest`/`find_slurm_array_retries`、`run.json` 校验（`src/utils/checkpoint.cc`）；格式同上游 JSON，文件位置 `.nemo_curator_metadata/.slurm_array_completion/` |
| `backends/ray_actor_pool/utils.py` 纯逻辑 | 已移植 | `NoResourcesAvailableError`、`available_actor_pool_resources`、`update_resource_baseline`、`calculate_optimal_actors_for_resources`（CPU/GPU 约束、num_workers/num_workers_per_node 上限截断告警、batch 数估计；可用量快照与节点数由调用方提供）（`include/curator/backends/ray_actor_pool/utils.h`）；查询 Ray 集群与 `time.sleep` 等待循环的函数不移植 |
| `backends/ray_actor_pool/executor.py` 纯逻辑 | 已移植 | `_parse_runtime_env`、`_get_actor_options`、`_get_stage_spec`（use_task_weights 非 RAFT 校验）、`_generate_task_batches`（加权 LPT 贪心复刻稳定降序排序与 (weight, len) argmin；非加权路径复刻 `numpy.array_split` 切分、空批丢弃与 numpy 错误消息）（`include/curator/backends/ray_actor_pool/executor.h`，以任务下标代替 Task 对象）；`RayActorPoolExecutor` 类不移植 |
| `backends/ray_data/utils.py` | 已移植 | `get_actor_compute_strategy_for_stage`（含 ray 2.57.0 `ActorPoolStrategy` 构造期校验的逐消息复刻，含 `str(ValueError(...))` 元组渲染）、`is_actor_stage`（`include/curator/backends/ray_data/utils.h`） |
| `backends/ray_data/diagnostics.py` 纯格式化 | 已移植 | `format_logfmt_event`（json.dumps/None/小写 bool 分派）、`execution_resource_fields`、`DiagnosticsInstallStatus`（`include/curator/backends/ray_data/diagnostics.h`）；install_* 猴子补丁与 `_milliseconds` 不移植 |
| `backends/ray_data/adapter.py`、`executor.py`、`ray_actor_pool/{adapter,raft_adapter,shuffle_adapter}.py` | 不移植 | Ray actor 类 / Ray Data UDF / 执行器，依赖 Ray 运行时与动态类创建 |
| `backends/xenna/executor.py` 纯逻辑 | 已移植 | `_default_pipeline_config` 默认值、`_get_pipeline_config`（config→默认→None 回退）、`__init__` 的 ignore_head_node 校验、`execute()` 的阶段 sizing 校验与 legacy 回退（严格保持上游校验顺序：spec 含 num_workers → 方法值校验 → legacy 值校验 → 双 per-node 冲突 → num_workers 与 per-node 冲突）（`include/curator/backends/xenna/executor.h`）；驱动 Cosmos-Xenna/Ray 的执行本体不移植 |
| `backends/xenna/adapter.py` 纯逻辑 | 已移植 | `CuratorRuntimeEnv`（保序 `format()`、`extra_env_vars` 初始化为 env_vars 副本且可被 Xenna 改写；`to_ray_runtime_env()` 不移植）、`stage_batch_size`（缺省 1）、`env_info` 判空、`create_named_xenna_stage_adapter` 的类名重命名语义（`include/curator/backends/xenna/adapter.h`）；XennaStageAdapter 类本体与 Xenna 资源/元数据转换不移植 |
| `backends/internal/raft/ray_comms.py` 校验逻辑 | 已移植 | `validate_nccl_root_location`（复刻上游 `in` 对字符串的子串语义）（`include/curator/backends/internal/raft/ray_comms.h`）；NCCL/uuid 会话机制不移植 |
| `fern/` | 不适用 | 文档站，非代码 |

已移植部分均有与上游的差分 parity 测试（`compare_source_ref`、`compare_judge`、
`compare_pipeline_backend`，覆盖 `BaseStageAdapter` task_id/resumability 与
slurm_array env/分片/resolve/retry 规划；`compare_portable_backends`，覆盖
backends/utils、ray_actor_pool utils/executor、ray_data utils/diagnostics、
raft ray_comms 与 xenna executor/adapter 的全部移植函数）。

## 模块覆盖（stages/text 其余子包清点）

上游 `stages/text` 除 filters/modifiers（上表）外的子包，逐个子包对齐状态：

| 模块 | 状态 | 说明 |
| --- | --- | --- |
| `modules/splitter.py`、`modules/joiner.py`、`modules/add_id.py` | 已移植 | `DocumentSplitter`（字面量分隔 explode+per-document segment id；null/非字符串文本按 pandas 宽容 `.str` 语义成为单 null 段）、`DocumentJoiner`（groupby 按键排序、text 列 `astype(str)` 拼接、其余列 first、缺失 segment_id 排尾、`max_length` 累加器路径含逐文档 segment 重编号、`__post_init__` 校验消息；null 文本拼接复刻 Python TypeError 消息）、`AddId`（task_id 前缀 id 生成、已存在列 ValueError）（`include/curator/stages/text/modules.h`，JSONL DocumentBatch 上操作，列序由调用方显式提供） |
| `utils/text_utils.py` 纯函数 | 已移植 | `get_paragraphs`/`get_sentences`/`get_ngrams`/`is_paragraph_indices_in_top_or_bottom_only`/`remove_punctuation`/`get_words`（复刻 lower→ASCII 标点 translate→按码点扫描、`strip()` 空白集、Final Sigma）（`include/curator/stages/text/text_utils.h`） |
| `utils/constants.py` | 已移植 | 全部数据常量与 6 个编译正则的匹配行为（`regex_alpha`/`regex_digit` 的 POSIX 类表直接从 `regex` 模块枚举：Unicode-aware alpha、ASCII-only digit；`regex_url` 复用 filters/detail 移植）（`include/curator/stages/text/constants.h`） |
| `modifiers/modifier.py` 字段归一化 | 已移植 | `_validate_and_normalize_modifiers`/`_normalize_input_fields`/`_normalize_output_fields`/`_get_modifier_stage_name`，ValueError/TypeError 消息逐字对齐（`include/curator/stages/text/modifiers/modifier.h`）；`Modify.process` 的 pandas apply 属容器层，不移植 |
| `utils/text_utils.py` 注释/docstring 提取、`utils/text.py` | 不移植 | 前者依赖 CPython `tokenize`/`ast` 模块行为；后者依赖 cuDF Series |
| `modifiers/unicode/` | 不移植 | 依赖 ftfy（见显式拒绝表） |
| `classifiers/` | 不移植 | 模型推理封装（aegis/quality/domain/fineweb_edu 等），需要推理运行时与模型权重 |
| `download/` | 不移植 | 网络下载/WARC 解析/html 正文提取框架（common_crawl/wikipedia/arxiv），依赖 fsspec/warcio/justext 等 |
| `embedders/`、`models/` | 不移植 | vLLM/分词器封装 |
| `experimental/translation/` | 不移植 | 翻译服务流水线（aws/google/nmt 后端） |
| `io/reader/{lance,parquet}.py`、`io/writer/{lance,parquet,megatron_tokenizer}.py` | 不移植 | 依赖 pyarrow/lance/分词器；JSONL 读写已移植（`stages/text/io/jsonl.h`） |
| `io/writer/utils.py` | 已移植 | `batched()`（分组宽度 n、尾部短组、空输入无输出、n < 1 逐字 ValueError 消息；Python `bool` 是 `int` 子类，`True`/`False` 行为同 1/0，C++ 以整型参数对应）（`include/curator/stages/text/io/writer/utils.h`，模板即头文件） |
| `io/reader/base.py`、`io/writer/base.py` | 不移植 | `DocumentReader`/`DocumentWriter` 抽象基类，fsspec/pyarrow 流封装，属容器层 |
| `filters/doc_filter.py`、`modifiers/doc_modifier.py` | 不移植 | `DocumentFilter`/`DocumentModifier` 抽象基类（`__call__`/pandas apply 模板），属容器层；C++ 端口以各具体过滤器的自由函数/类对应 |
| `deduplication/removal.py`、`removal_workflow.py`、`semantic.py` | 不移植 | 依赖 parquet 读取与 embedding；exact dedup 已在 `stages/deduplication/exact` 移植 |

`compare_stages_text_modules` 差分覆盖以上全部已移植函数（上游 pandas 代码直接执行对比）；
`compare_stages_text_io` 覆盖 `batched()`（上游 generator 代码直接执行对比，含 n < 1 错误消息与 bool/int 语义）。

## 模块覆盖（stages 其余子包：audio / image / interleaved / math / synthetic / video）

上游 `stages/` 除 text、deduplication/exact 外的子包，逐个对齐状态：

| 模块 | 状态 | 说明 |
| --- | --- | --- |
| `math/download/mime_types.py` | 已移植 | 4 个 MIME 类型集合（TEXT/HTML × header/magic，共 81 项，`std::set` 镜像 membership）（`include/curator/stages/math/download/mime_types.h`） |
| `math/modifiers/merge_chunks.py` | 已移植 | `ChunkMergeStage.process`：dedup(keep first)、标记/null/空/换行过滤、(groupby, chunk_id) 排序、concat（pandas `.astype(str)` 含数值列 null→"nan"/对象列 null→"None" 的 dtype 推断）、sum（NaN 跳过、含 null 转 float）、first（首个非 null）、max_text_length 后过滤（Python len）（`include/curator/stages/math/modifiers/merge_chunks.h`，JSONL DocumentBatch 上操作） |
| `interleaved/utils/constants.py` | 已移植 | 3 个默认扩展名元组（保序）（`include/curator/stages/interleaved/utils/constants.h`） |
| `interleaved/utils/validation_utils.py` | 已移植 | `resolve_storage_options`（source_storage_options 非空 dict 优先，回退 io_kwargs）、`validate_and_project_source_fields`（reserved 键 ValueError 消息逐字、缺失键补 None 告警、dict/list 值 `json.dumps(ensure_ascii=False)` 重导出）（`include/curator/stages/interleaved/utils/validation_utils.h`） |
| `interleaved/filter/image_to_text_ratio_filter.py` | 已移植 | `content_keep_mask`：按 sample_id 分组（null 键 groupby 丢弃→fillna 保留）、modality 计数、`len(str(text).split())` 词数（Python 空白集）、min/max ratio 区间（默认 max 为 inf）（`include/curator/stages/interleaved/filter/image_to_text_ratio.h`） |
| `synthetic/nemotron_cc/prompts.py` | 已移植 | 7 个 prompt 常量（2 个 system prompt + 5 个含 `{document}` 占位符的模板，逐字符对齐）（`include/curator/stages/synthetic/nemotron_cc/prompts.h`） |
| `synthetic/omni/utils/conversation.py` | 已移植 | `ConversationSample`/`Message`/`Media` 的 `to_dict`/`from_dict`：媒体类型判别（`t` 假值回退 `type` 别名）、未知类型/非字符串 `t`/意外或缺失 kwarg 的 TypeError/ValueError 消息逐字（kw_only dataclass 消息复刻）、sender 与媒体字段以原始 JSON fragment 往返保真（`include/curator/stages/synthetic/omni/utils/conversation.h`） |
| `stages/audio/*`（159 文件） | 不移植 | 语音 ASR/TTS/分离/说话人模型推理（TensorRT/torch/nemo 模型权重） |
| `stages/image/*` | 不移植 | CLIP/aesthetic/nsfw 模型推理（torch）、pyarrow 去重与 IO；`io/convert.py` 为 ImageObject 属性投影容器层，C++ 端口无 ImageBatch 对应物 |
| `stages/video/*` | 不移植 | ffmpeg 子进程预览/抽帧、transnetv2 镜头切分、cosmos_embed1/CLIP/aesthetic/motion 模型（av/torch/numpy）、vLLM caption、视频写盘 |
| `math/modifiers/chunking.py` | 不移植 | `TokenSplitterStage` 依赖 transformers AutoTokenizer（分词边界无法 C++ 复刻） |
| `math/modifiers/llm_cleanup.py`、`math/classifiers/finemath.py` | 不移植 | vLLM 推理 / torch+transformers 分类器 |
| `math/download/extract.py`、`html_extractors/lynx.py` | 不移植 | python-magic + resiliparse 编码检测 / ftfy + lynx 子进程 HTML 提取 |
| `stages/interleaved` 其余 | 不移植 | blur/qrcode 过滤器（cv2 Laplacian/QRCodeDetector）、`schema.py`（pyarrow 类型协调）、`materialization.py`（fsspec/PIL/tar 字节物化）、`io/*`+`lance/*`（pyarrow/webdataset/lance）、`pdf/nemotron_parse/*`（推理服务）、`stages.py`（抽象基类+字节物化迭代）、`clip_score_filter.py`（CLIP 模型） |
| `stages/synthetic` 其余 | 不移植 | data designer / nemotron_cc / omni OCR 等 LLM 数据生成流水线（需要推理运行时与 NeMo 生态） |

`compare_stages_remaining` 差分覆盖以上全部已移植项（上游模块直接 exec / pandas 执行对比，
含 conversation 全部错误消息路径与 merge_chunks 的 dtype 推断路径）。

## 模块覆盖（终审：utils / core / metrics / tasks 剩余）

对全包逐文件终审后补齐的最后一批，之后上游 `nemo_curator` 无未清点文件：

| 模块 | 状态 | 说明 |
| --- | --- | --- |
| `utils/prompts.py` | 已移植 | 12 个 prompt 模板常量（HTML→text、数学主题分类、代码质量评分、MIND 七种对话范式，`{text}` 占位符保留）（`include/curator/utils/prompts.h`，AST 生成） |
| `utils/column_utils.py` | 部分移植 | `resolve_filename_column`（true→`file_name`/false→无/字符串→本身，非法值 ValueError 消息逐字）；两个 pyarrow→pandas dtype 映射不移植（返回 pandas/pyarrow dtype 对象，行为随 pandas 版本变化，C++ 无对应类型系统） |
| `utils/decoder_utils.py` | 部分移植 | `find_closest_indices`（单调数组最近下标，并列取左、越界取末）；视频解码/元数据提取（av/PyNvVideoCodec）不移植 |
| `utils/writer_utils.py` | 部分移植 | `JsonEncoderCustom.default` 的 UUID 分支（复用 cosmos `parse_python_uuid` 的 uuid.UUID() 接受规则，规范 8-4-4-4-4 小写；非法输入抛 uuid 模块消息）；write_* 写盘函数不移植 |
| `core/constants.py`、`core/serve/constants.py` | 已移植 | Ray/Serve 默认端口与超时（15+7 项，两个重名常量 serve 侧以 `serve_` 前缀区分）、`WORKER_NODE_LABEL`/`NOSET_CUDA_RUNTIME_ENV` JSON fragment（`include/curator/core/...`） |
| `metrics/constants.py` | 已移植 | Prometheus/Grafana YAML 模板（format 占位符逐字）与端口/pid 文件名常量；默认 metrics 路径上游内嵌 `os.getuid()`，C++ 以 uid 为参数 |
| `stages/deduplication/fuzzy/utils.py` | 已移植 | 3 个 fuzzy-dedup 保留列名（头文件常量） |
| `stages/text/models/utils.py` | 部分移植 | `format_name_with_suffix`（末段 `/` 分割、`-`→`_`、Python lower）+ 4 个批字段常量；`clip_tokens` 依赖 torch 不移植 |
| `tasks/file_group.py` | 已移植 | `FileGroupTask.get_deterministic_id`（排序路径的确定性哈希，`include/curator/tasks/file_group.h`） |
| `tasks/lance.py` | 已移植 | `LanceReadTask.get_deterministic_id`（`[path, str(version), *map(str, ids)]` 哈希） |
| `tasks/ocr.py` | 部分移植 | `OCRDenseItem.from_dict`/`join`（bbox 缺省 [0,0,0,0]、假值文本归 ""、join 空输入 valid=False、bbox 并集）；OCRData 容器（ImageTaskData 子类）不移植 |
| `utils/split_large_files.py` jsonl 切分 | 已移植 | `split_jsonl_file_by_size`（`src/utils/split_large_files.cc`）：与上游逐字节一致（分片名 `<名>_<序号>.jsonl`、超长单行单独成片、末尾无换行、CRLF、多字节字符、空文件），用上游生成的 `tests/fixtures/split_jsonl_golden.txt` 比对（`curator.split_large_files`）。parquet 切分与远程存储不移植。 |
| `utils/` 其余（atomic_io、client_utils、gpu_utils、hf_download_utils、lance、merge_file_prefixes、nvcodec_utils、operation_utils、performance_utils、ray_utils、retry_manifest、storage_utils、vllm_utils、windowing_utils） | 部分移植 | `atomic_io`（`write_json_atomically`/`write_json_atomically_if_absent`/`fsync_directory`）、`retry_manifest`（`CompletionManifest`/`read_completion_manifests`）、`resumability_actor`（文件/JSON 兼容层 `ResumabilityState`）已移植到 `src/utils/checkpoint.cc`；`resumability_client` 的 Ray actor 调用不移植；其余仍不移植（fsspec/Ray/GPU/vLLM/torch 依赖） |
| `models/` 全部 | 不移植 | 模型推理封装（ASR/TTS/CLIP/NSFW/aesthetic/transnetv2/vLLM/omni 等），`prompt_formatter.py` 依赖 torch+transformers |
| `tasks/audio_task.py` | 不移植 | `_AttrDict` 属性字典是 Python 运行时习惯用法（C++ 直接以 map 访问），AudioTask 属 Task 容器层 |
| `metrics/utils.py`、`config/run.py`、`pipeline/*`、`core/` 其余 | 不移植 | 安装下载子进程、hydra/omegaconf 配置、管道执行框架、推理服务框架 |

`compare_final_misc` 差分覆盖以上全部已移植项（上游模块直接 exec / numpy 执行对比，含
resolve_filename_column 与 json-uuid 错误消息路径）。

## 模块覆盖（cosmos-xenna v0.2.0 第三方纯逻辑）

`nemo_curator` 依赖的 cosmos-xenna 包中不依赖 Rust 扩展/Ray 运行时的纯逻辑，按上游包
布局镜像到 `include/curator/third_party/cosmos_xenna/`：

| 模块 | 状态 | 说明 |
| --- | --- | --- |
| `utils/approx.py` | 已移植 | `float_eq/gt/lt/gte/lte`、`is_almost_whole`（EPSILON=1e-6，上游 `60 * 3.0` 等浮点边界按 double 复刻）（`include/curator/third_party/cosmos_xenna/utils/approx.h`） |
| `pipelines/private/specs.py` 纯逻辑 | 已移植 | `StageSpec.name`（`Stage %02d - %s`）、`StageSpec.validate`（双 sizing 冲突 ValueError，复刻 f-string `{self.num_workers=}` 调试渲染）、`override_with_pipeline_params`（8 字段 None 回退）、`PipelineConfig`/`StreamingSpecificSpec` 默认值与 attrs repr（含 `ExecutionMode`/IntEnum `VerbosityLevel` 的 `<...: n>` 渲染）、`DashboardSpec.get_ip`、`PipelineSpec.__str__`/`_format_stage_spec`（`required_resources` 为 Rust 渲染，由调用方提供文本）、`make_actor_pool_stage_from_stage_spec` 的 6 项非 None 断言（按上游顺序、空消息）与 `modify_cuda_visible_devices_env_var` 判定（`include/curator/third_party/cosmos_xenna/pipelines/private/specs.h`）；`Stage` ABC、`WrappedStage` 编排与 Ray 执行本体不移植 |
| `pipelines/private/resources.py` 纯逻辑 | 已移植 | `parse_visible_cuda_devices`（Python `int()` 语义含 PEP 515 下划线/符号 + `uuid.UUID()` 语义含 `urn:`/`{}`/连字符/int(hex,16)  quirks，128 位范围校验）、`filter_gpus_by_cuda_visible_devices`（下标/全 UUID/短前缀 startswith，大小写敏感）、`_get_gpus`（按下标排序+Ray 数量截断）、`_get_cpu_count`（仅 float 生效）、`PoolOfResources`、`Resources.to_dict/to_pool`、`ClusterResources.total_pool/num_nodes`（保 dict 插入序累加）、`DistributedExecutionParams` env 互转（KeyError/int() 错误消息复刻）、`WorkerMetadata.make_dummy/distributed_execution_params`（`include/curator/third_party/cosmos_xenna/pipelines/private/resources.h`）；Rust 支撑的 WorkerShape/WorkerGroup、pynvml GPU 发现、Ray 集群查询不移植 |

cosmos_xenna 是纯 Python，parity（`compare_cosmos_xenna`）直接 exec vendored 上游代码
（attrs 以 dataclass shim 复刻）；上游 `specs.py`/`resources.py` 中出现的 Unicode Nd 数字
等极端 `int()` 输入未覆盖。

## 刻意偏差（与上游的有意差异）

1. **诊断输出到 stderr**（上游部分输出到 stdout）；正常结果仍在 stdout。
2. **仅支持 UTF-8** 输入解码（上游 Python 为 Unicode 字符串）。
3. **对齐 CPython 3.10.16**：`str.lower()`（含 Final Sigma）、`repr()`（引号选择
   与可打印性判定完全对齐：ASCII 控制字符 `\xXX`、非 ASCII 不可打印码点按
   `\xXX`/`\uXXXX`/`\UXXXXXXXX` 转义，依据 Unicode 13.0.0 `str.isprintable` 表）、
   `str.isalpha()`（Unicode 13.0.0 码表）、`int()`/`float()`（Unicode Nd、PEP 515
   下划线、inf/nan、任意精度 `line_max`）、`csv.reader`/`DictReader`（excel dialect、
   field limit 131072、NUL 拒绝）、`str.strip()` 空白集（含 U+001C–U+001F）。
   孤立代理项（lone surrogate，如 JSON 文本中的 `\udc00`）上游 `json.loads` 可装入
   str，C++ 按原始码点编码为非规范 UTF-8 字节。
4. **直方图文件仅支持本地路径**：不支持上游的下载逻辑，需通过 `--cache-dir` 提供
   本地 histogram 文件。
5. **退出码约定**：参数/构造错误 exit 2，运行期打分错误（如 `ZeroDivisionError`）
   exit 1；`per-extension` 的 `lang=None` 未暴露为 CLI 选项。
6. **Slurm env 整数范围**：`NEMO_CURATOR_SLURM_ARRAY_*` 解析复刻 Python `int()` 语法
   （空白、符号、PEP 515 下划线），但超出 `long long` 范围的值按
   "must contain an integer" 拒绝（Python int 为任意精度）。
7. **`constants.py` POSIX 类表**：从本机 `regex` 模块（2025.11.3）枚举生成，
   Unicode 版本跟随该模块而非 CPython 3.10 的 Unicode 13。
8. **modules 排序**：`DocumentJoiner` 的 segment_id 排序为稳定排序；上游 pandas
   `sort_values` 默认 quicksort，同一文档内重复 segment_id 的顺序可能不同（parity
   用例不含重复 segment_id）。groupby 的 dropna、混合类型键排序（数字在前）与
   单列混合键 `TypeError` 均已按上游 pandas 行为对齐。
9. **JSONL 写出浮点格式**：已按 pandas `to_json` 逐字节对齐——列级数字分类（int 列
   含 null 或 int/float 混合时整列按 float 渲染）、双精度渲染算法
   （v==0→`0.0`、1e-16<|v|≤1e16 走 `%.10f` 去尾零补 `.0`、否则 `%.10g`），parity 新增
   `jsonl-write` op 与 `pd.DataFrame(rows).to_json(lines=True, orient="records",
   force_ascii=False)` 逐字节比对。残留边界：嵌套 struct/list 内的数字不做列级规范化
   （经 pyarrow 回环，无法在本机验证）。
10. **RepeatingTopNGramsFilter 平局**：上游 `max(counts, key=...)` 的遍历序来自
    `set(ngrams)`，受哈希随机化影响、进程间不可复现；端口固定取首次出现最早的
    n-gram（确定性；同长度 n-gram 的移除计数相同，仅临界命中次数可能不同）。
11. **异常类型映射**：Python `ValueError`/`TypeError` 统一映射
    `std::invalid_argument`，`KeyError` 映射 `std::runtime_error` 且消息取
    `str(KeyError)`（字段 repr，如 `'id'`）。
12. **llm_judge 整数溢出**：judge 分数超出 int64 时 C++ 抛
    `integer score exceeds 64 bits: ...` 拒绝；上游 Python `int` 为任意精度（LLM
    实际返回的分数不会超出 int64，差异仅在构造用例中可见）。

## 目录结构（镜像上游 nemo_curator 包布局）

```
include/curator/                     公共头文件，目录与上游包模块一一对应
├── python_semantics.h               CPython 3.10 Unicode 语义公共工具
├── ordered_map.h                    保插入序的 string map（record/JSON 对象存储，Python dict 语义）
├── pipeline.h                       管道阶段基础设施
├── stages/
│   ├── text/
│   │   ├── filters/                 ← stages/text/filters/
│   │   │   ├── doc_filter.h         DocumentFilter（doc_filter.py）
│   │   │   ├── score_filter.h       Score/ScoreFilter/stages::{Score,Filter}（score_filter.py）
│   │   │   ├── heuristic.h          string.py + repetition.py 启发式过滤器
│   │   │   ├── code.h               code.py 纯过滤器（num_lines/xml_header/alpha）
│   │   │   ├── per_extension.h      PerExtensionFilter
│   │   │   └── histogram.h          HistogramFilter
│   │   ├── modifiers/               ← stages/text/modifiers/
│   │   │   ├── doc_modifier.h       DocumentModifier
│   │   │   ├── modifier.h           Modify 字段归一化/校验（modifier.py 纯逻辑）
│   │   │   ├── string.h             line/quotation/url/markdown remover、slicer、newline_normalizer
│   │   │   ├── c4.h                 BoilerPlateStringModifier
│   │   │   └── fasttext_label.h     FastTextLabelModifier
│   │   ├── modules.h                DocumentSplitter/DocumentJoiner/AddId（modules/*.py）
│   │   ├── text_utils.h             get_paragraphs/get_ngrams/get_words 等（utils/text_utils.py）
│   │   ├── constants.h              utils/constants.py 数据与正则匹配行为
│   │   └── io/jsonl.h               JSONL 读写（io/reader.py、writer.py）
│   │       └── writer/utils.h       batched()（io/writer/utils.py）
│   ├── math/
│   │   ├── download/mime_types.h    math/download/mime_types.py MIME 集合
│   │   └── modifiers/merge_chunks.h ChunkMergeStage（math/modifiers/merge_chunks.py）
│   ├── interleaved/
│   │   ├── utils/constants.h        默认扩展名元组（interleaved/utils/constants.py）
│   │   ├── utils/validation_utils.h resolve_storage_options / validate_and_project_source_fields
│   │   └── filter/image_to_text_ratio.h  图文比 keep-mask（image_to_text_ratio_filter.py）
│   ├── synthetic/
│   │   ├── nemotron_cc/prompts.h    Nemotron-CC prompt 常量（prompts.py）
│   │   └── omni/utils/conversation.h ConversationSample to_dict/from_dict（conversation.py）
│   ├── detail/fragments.h           raw-JSON-fragment 共享 helper（Python 语义）
│   ├── deduplication/exact_dedup.h  ← stages/deduplication/exact
│   └── deduplication/fuzzy/utils.h  fuzzy-dedup 保留列名（fuzzy/utils.py）
├── core/
│   ├── constants.h                  Ray/Serve 默认端口与超时（core/constants.py）
│   └── serve/constants.h            子进程/placement 超时与运行环境 fragment
├── metrics/constants.h              Prometheus/Grafana 模板与端口常量（metrics/constants.py）
├── tasks/                           ← tasks/
│   ├── document.h                   DocumentBatch（document.py）
│   ├── interleaved.h                source_ref 定位器（interleaved.py）
│   └── video.h                      Clip/ClipStats/Video 纯逻辑（video.py）
├── eval/llm_judge.h                 ← eval/llm_judge/workflow.py _keep_judge_score
├── backends/                        ← backends/
│   ├── base.h                       BaseExecutor/BaseStageAdapter（base.py 纯逻辑）
│   ├── utils.h                      merge_executor_configs/worker sizing 校验（utils.py 纯逻辑）
│   ├── slurm_array.h                SlurmArrayConfig/分片/resolve/重试规划（slurm_array.py 纯逻辑）
│   ├── local.h                      本地顺序执行器（port-local，CLI 使用；上游无对应模块）
│   ├── ray_actor_pool/              ← ray_actor_pool/
│   │   ├── utils.h                  actor 数资源计算（utils.py 纯逻辑）
│   │   └── executor.h               _parse_runtime_env/_get_actor_options/_get_stage_spec/_generate_task_batches
│   ├── ray_data/                    ← ray_data/
│   │   ├── utils.h                  ActorPoolStrategy 参数选择 + is_actor_stage
│   │   └── diagnostics.h            format_logfmt_event/execution_resource_fields
│   ├── internal/raft/               ← internal/raft/
│   │   └── ray_comms.h              validate_nccl_root_location
│   └── xenna/                       ← xenna/
│       ├── executor.h               默认配置/阶段 sizing 校验（executor.py 纯逻辑）
│       └── adapter.h                CuratorRuntimeEnv/stage_batch_size/env_info（adapter.py 纯逻辑）
├── third_party/                     第三方上游包（cosmos-xenna v0.2.0）
│   └── cosmos_xenna/                ← cosmos_xenna/（纯逻辑移植，namespace private_ 对应 private/）
│       ├── utils/approx.h           float_eq/gt/lt/gte/lte/is_almost_whole
│       └── pipelines/private/       StageSpec/PipelineConfig/PipelineSpec 格式化、
│           ├── specs.h              make_actor_pool_stage_from_stage_spec 纯逻辑
│           └── resources.h          CUDA_VISIBLE_DEVICES 解析/GPU 过滤/资源池/env 互转
└── utils/                           ← utils/
    ├── hash_utils.h                 get_deterministic_hash
    ├── grouping.h                   split_by_chunk_size / split_into_n_chunks / pairwise
    ├── file_utils.h                 纯字符串文件工具
    ├── prompts.h                    prompt 模板常量（prompts.py，AST 生成）
    ├── column_utils.h               resolve_filename_column（column_utils.py）
    ├── decoder_utils.h              find_closest_indices（decoder_utils.py）
    └── writer_utils.h               JsonEncoderCustom UUID 分支（writer_utils.py）
├── tasks/file_group.h               FileGroupTask 确定性 id（file_group.py）
├── tasks/lance.h                    LanceReadTask 确定性 id（lance.py）
├── tasks/ocr.h                      OCRDenseItem from_dict/join（ocr.py）
└── stages/text/models/utils.h       format_name_with_suffix + 批字段常量（models/utils.py）
src/                                 实现，目录与 include/ 镜像
├── detail/                          私有：Unicode 码表（python_semantics_data.h）、SHA/MD5、
│                                    启发式数据表（english_heuristic_data.h 等）
└── main.cc                          curator-cpp CLI
tests/                               pipeline_test.cc、score_filter_test.cc、cli_test.cmake、
                                     score_filter_parity.py（差分 parity 驱动）
upstream/                            vendored 上游参考源码（逐字节一致；parity 优先加载此副本，
                                     存在上游检出时校验无漂移）
├── nemo_curator/backends/xenna/     adapter.py / executor.py / __init__.py（自 Curator@0bbc562c 拷贝）
└── cosmos_xenna/                    utils/{approx,verbosity}.py、
                                     pipelines/private/{specs,resources}.py（自 cosmos-xenna v0.2.0
                                     (tag 9c92a674，即 Curator pyproject 钉死的版本) 拷贝，逐字节
                                     sha256 清单内嵌于 parity，漂移即失败）
```

未移植的上游模块（models、metrics、fuzzy dedup、分布式执行后端等）无对应头文件，
原因见上方"模块覆盖"矩阵。
# curator-cpp
