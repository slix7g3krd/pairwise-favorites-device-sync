# pairwise-favorites-device-sync

## 领域

应用开发

## 主题

收藏与跨设备同步

## 需求（用户反馈的六类事故）

1. 手机收藏文章，平板打开列表没有，**下拉刷新后才出现**。
2. 收藏按标题去重，**两篇同名文章被合并成一条**，点开只剩一篇。
3. 离线收藏进入队列，恢复网络后**重复提交**，列表出现两条相同记录。
4. 取消收藏后另一台设备**仍显示已收藏**，点进去提示不存在。
5. 收藏数量超过上限时新收藏**被静默丢弃**，用户以为收藏成功。
6. 列表长期依赖手动刷新，多端状态漂移（漏推、幽灵记录、陈旧字段）。

## 修复方针与落点（`fullstack/favorites.py`，纯标准库、确定性实现）

| # | 事故现象 | 修复方针 | 入口函数 | `fn(1)` canonical 证据（全部 checks 为真） |
| --- | --- | --- | --- | --- |
| 1 | 平板要下拉刷新才看到手机新收藏 | **同步按变更推送** | `fav_push_change` | 手机收藏后平板未刷新即出现（`tablet_visible_without_refresh`）；总线发布 1 次/投递 2 台在线设备；离线设备重连按变更日志补推成功；朴素 pull-only 对照刷新前 0 条、刷新后 1 条 |
| 2 | 同名两篇文章被合并、只剩一篇 | **去重按内容标识** | `fav_content_id` | 身份键为 `content_id`/规范 URL/内容哈希；同名不同文 `art-1001`/`art-2002` 各自保留；同一 `art-3003` 改名且带 `utm/spm` 参数合并为 1 条（`merged_count=2`）；朴素标题键会吞掉 `art-2002` 并把同内容拆成两条 |
| 3 | 离线队列恢复后重复提交产生两条 | **提交按幂等键** | `fav_idempotent` | 离线操作入队并带幂等键；flush 首次创建 1 条；同键重试 2 次均返回同一 `favorite_id`（`idempotent_replays=2`）；服务端该内容仅 1 行、队列 `done`；换键同内容由内容标识兜底去重；无键朴素队列产生 3 行 |
| 4 | 一端取消，另一端仍显示已收藏、点开不存在 | **取消按广播** | `fav_cancel_broadcast` | 取消写 `favorite_cancelled` 墓碑事件并广播手机+平板；平板列表即时移除，`open_content` 返回 `favorite_not_found` 结构化错误；离线笔记本重连补到 add+cancel 后同样一致；取消键重试幂等 |
| 5 | 超上限静默丢弃、用户误以为成功 | **上限按显式提示** | `fav_limit_hint` | cap=3 时第 4 篇返回 `favorite_limit_exceeded` + `limit/current/remaining` + `hint/user_message`；服务端不建记录、设备视图带 notice、`can_add=False`；同键重试仍给提示；取消 1 篇后新键重试成功；朴素实现静默丢弃且客户端谎报“已收藏” |
| 6 | 多端列表漂移、靠刷新对账 | **列表按服务端对账** | `fav_reconcile` | 构造缺 R2、R4 幽灵、R1 陈旧标题的平板本地状态；`reconcile` 一次检出 `added=[R2]`、`removed=[R4]`、`updated=[R1]`；以服务端快照收敛后键序列与服务端一致，二次对账 `drift=False`，审计记录 `list_reconciled` |

端到端总回放：`replay_favorites(1)` 用一条 16 步事件轨迹（设备上线/新增/取消/
离线入队/重连/flush/重复提交/超限/注入漂移/对账）同时覆盖六项修复，
`all_six_fixed=True`，六个 proof 全为真。

## 架构

- `content_key()` / `canonical_url()` / `normalize_title()`：内容标识与标题归一化；
  标题永远不是身份键，NFKC 归一 + 追踪参数剔除保证同一内容可聚合。
- `FavoriteServer`：收藏真相（records + content 索引）、append-only `change_log`、
  `AuditLog` 单调 seq、`IdempotencyTable` 幂等去重、上限守卫、`ChangePushBus` 广播。
- `DeviceClient`：订阅推送并应用事件、本地列表/详情、`OfflineQueue` 离线排队与
  幂等 flush、`connect()` 变更日志补推、`refresh()`/`reconcile_with_server()` 对账。
- `FavoritesApp`：装配服务端与多设备的门面；`reconcile_lists()` 为纯函数 diff。
- 九个生命周期入口：`load_favorites`（配置 JSON/字典/默认合并）、`build_favorites`
  （装配系统，非法配置安全回退）、`render_favorites`（纯数据视图模型）、
  `validate_favorites` / `validate_record` / `validate_config`（错误列表）、
  `metrics_favorites`（数量/去重/设备分布/同步计数/六项达成）、
  `audit_favorites`（审计轨迹或 canonical 报告）、`fallback_favorites`
  （缓存兜底 + 队列保留 + 结构化错误）、`determinism_favorites`（固定种子两遍一致）、
  `replay_favorites`（事件时间线回放）。

所有入口对契约调用 `fn(1)` 都返回非 None；六个修复入口与生命周期 `(1)` 报告
均为可 JSON 序列化的纯数据/证据；模块仅用 Python 标准库，不触碰墙钟与全局随机。

## 目录

- `fullstack/__init__.py`
- `fullstack/favorites.py`：15 个入口 + 可执行领域模型与六个 canonical 场景
- `tests/test_favorites.py`：仓库自带 15 个契约用例（`fn(1) is not None`）
- `tests/test_favorites_behavior.py`：28 个行为回归用例，把六类事故钉到真实 API
- `verify_favorites.py`：仓库外可直接运行的六项修复行为自检（`python3 verify_favorites.py`）
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q          # 43 passed：15 契约 + 28 行为回归
python3 verify_favorites.py  # 独立行为自检，全部 PASS，退出码 0
```

初始状态：15 个契约用例全部因 `NotImplementedError` 失败；当前状态：全部通过。
