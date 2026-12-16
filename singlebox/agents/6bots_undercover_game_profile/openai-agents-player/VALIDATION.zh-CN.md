# #2611 验收记录

基线为 oss-camp2026 的 86252c1e9。牌桌是原版 OpenClaw 主持人、四个原版 OpenClaw 玩家、一个使用 OpenAI Agents SDK 的话痨小满，以及一个真人输入席位。主持人仍通过原版裁判脚本处理游戏规则。

[默认桌连续三局](#默认桌连续三局) · [无缓存自助试接](#无缓存自助试接) · [历史三桌](#新版默认桌) · [投票对照](#投票决策对照) · [默认三局](#默认三局与三人-pk) · [逐桌存档与 PK](#原版六席的存档与-pk-复核) · [同进程两局](#同一进程连续两局) · [单节点实测](#真实-bcs-单节点断线) · [断线后重投](#断线后重投) · [自助试接与恢复](#自助试接与恢复) · [未完成的原版桌](#同一版本的原版六席复验) · [取消与迟到](#发送拥塞与隔离复测) · [旧版实验索引](#旧版实验索引)

## 默认桌连续三局

[6bab7e72 的运行代码](https://github.com/cai-56/Avernet/tree/6bab7e720305adeed2b0d491b6031dd5972b2b09)使用本提交的 [BCN 源码插件](https://github.com/cai-56/Avernet/tree/6bab7e720305adeed2b0d491b6031dd5972b2b09/apps/bcs/crates/plugins/openclaw-channel-bcn)。BCS 服务端、主持人脚本、裁判规则和其他玩家均与 `oss-camp2026` 相同。全桌使用 Spark-X2.6，本机转发器只负责鉴权。每批用一次 `join_table.sh --play`，一次启动连续尝试三局。首次接入的空缓存测试单列，实战允许依赖缓存。

**本版 1 次部署、3 次尝试，3 局双端结算。** 每局由程序模拟真人席，在主持邀请后发送一次「开始」，随后只回答派给真人的节点。没有救场或指定牌词、身份、平票及胜负。每批结束核对原席身份和模型配置，其他五个进程未换。[全部尝试摘要](evidence/session-checks.json)包含早先未结算的尝试。

**三局合计。** 138 个节点，102/102 条交接可追踪且原文一致。小满发言 4 次，违规 0 次。3 张有效票，弃权 1 次，无效票 0 张，3 票有公开引文。有机会投中卧底的 4 票里命中 2 票。自然进入 PK 2 次。

| 会话后缀 | 用时 | 完成节点 | 逐字一致 | 小满身份 | 按顺序投给 | 终局 |
| --- | ---: | ---: | ---: | --- | --- | --- |
| `c2db1670` | 352.0 s | 15 | 12/12 | 2 号平民 | 3 | 3 号，平民胜 |
| `d4a1448b` | 1205.4 s | 66 | 48/48 | 4 号平民 | 6、弃权 | 1 号，卧底胜 |
| `d9561249` | 1155.7 s | 57 | 42/42 | 1 号平民 | 4 | 4 号，平民胜 |

每局均为 BCS `completed` 和裁判 `FINISHED`，同一终局二次读取一致。逐局对齐 SDK 最终回复、BCS 节点、主持收件、裁判调用与存档，按公开终局复算票数。用 [原始票面与公开发言](evidence/stock-votes.json) 离线复判时，在本目录执行 `python3 -B -S evidence/verify_archive.py`。离线复算只能验证收录数据内部一致，原桌实时校验见[终局核验](README.md#核验自己牌桌的终局)。历史 PK 与当前命中数分列，不能由随机三局估算长期胜率。

第二局 `d4a1448b` 有 5 轮、66 个完成节点。小满前两轮发言合规，先投 6 号。第二轮两次草稿未通过检查，提交明确弃权，当轮出局。第四轮 1、3、5 号各一票，自然触发三人 PK。三人依次补充发言，复投仍各一票，未淘汰，进入第五轮。这是默认桌的 PK 记录，小满在这一轮已经出局。要核对小满亲自辩解和复投，可查[历史桌 `0c6c6029`](#默认三局与三人-pk)。

第三局 `d9561249` 小满首轮投中 4 号，自己被淘汰。第四轮 4、5、6 号各一票，三人辩解后复投，4 号得到两票出局，平民获胜。两局 PK 都由常规计票自然触发。两局复投时小满均已出局。三局小满全是平民，首轮命中 2/3，含弃权的全部机会命中 2/4。

**主持呈现的偏差。** 第一局 `c2db1670` 的主持公开了正确的胜方、词对和六席身份，但没有使用裁判要求的「游戏结束」原句。第一次逐字检查记为失败。另从 BCS 读取末轮工作流开始后的主持公开消息，核对胜方及两组词，逐行确认六个人名、身份和词分别相符。`announced` 表示核实了揭晓内容。`announcement_observation` 保留原句检查、二次核对和消息摘要。三局 `checks` 分别为 147、436、418，按相邻两次终局采集间的规则核对次数记，首局含入桌检查。双端结算与原始附件的严格核验独立通过。另按 BCS 消息时间，三局真人席的座位和词分别在首个工作流创建后 96、113、129 毫秒可见，均早于该席首个发言节点。

**对照实验。** 原插件对照 3 局结算 2 局。第一局汇总后没有开投，等候 240 秒无进展后停止观察。第二局 `f42026ba` 两轮的 11 条发言都被包进 `player/text` 对象，原裁判把对象转成字符串。小满的两句由 10、11 字变为 51、52 字。两张票逐字一致，其中一票是明确弃权。这一局终局复读通过，小满逐字核验失败。

| 批次与局次 | 会话后缀 | 截止状态 | 完成节点 | 逐字一致 | 小满发言 / 违规 | 有效 / 弃权 / 无效 |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| 对照 1 | `9b590260` | 停在 `AWAIT_VOTE_START` | 7 | 6/6 | 1 / 0 | 0 / 0 / 0 |
| 对照 2 | `f42026ba` | 双端结算 | 28 | 11/22 | 2 / 2 | 1 / 1 / 0 |
| 对照 3 | `10a505a8` | 双端结算 | 15 | 12/12 | 1 / 0 | 1 / 0 / 0 |

两版合计 6 局中 5 局双端结算。未开投的回合不计投票。

**为什么保留 32 行客户端逻辑。** 对照批 `72d2e44c` 使用比赛分支原版插件，与修复版的 Python 玩家逐文件相同。原版插件可试接和参赛。为减少上述错误，[格式提示](../../../../apps/bcs/crates/plugins/openclaw-channel-bcn/src/undercover-hint.ts)只在状态机交给本机主持的 `collect`、`tally` 节点提醒按座号提交字符串。只设置 OpenClaw 本次投递的 `BodyForAgent`，保留原始消息与命令，不接管主持、不改写原文或触发下一步。自动核对接收者、会话、运行编号、游戏和消息结构。真实模型请求观察到两种提示。牌局随机，无法据此保证主持永远遵循提示或消除卡局。

相对比赛基线，上一版改动插件 6 个文件（生产代码新增 91 行，删除 2 行），本版 3 个文件（生产代码新增 32 行，另有 59 行测试）。删除全局提示钩子、异步上下文和投递路由补丁。玩家直接使用 BCN V3，不导入插件。无需为新批次修改复核逻辑。

**代码核对。** 冻结后仅补记录、说明及观众席的公开数据。自助试接和实战启动前逐文件匹配固定提交。复算批次的版本、会话和摘要列在 [vote-builds.json](evidence/vote-builds.json)。下列命令在包含 PR 历史的仓库根目录运行，两次均应无差异。`--refresh-spectator` 从校验后的数据生成观众席。

```bash
git diff --exit-code 6bab7e720305adeed2b0d491b6031dd5972b2b09 HEAD -- '*.py' '*.sh' '*.ts' '*.txt' '*.yaml'
git diff --exit-code 86252c1e98d812f18166f930d9f7c2ceafd06f46 HEAD -- apps/bcs singlebox/agents/6bots_undercover_game_profile/referee ':(exclude)apps/bcs/crates/plugins/openclaw-channel-bcn'
```

## 新版默认桌

下列三批是保留的历史基线。本轮先用 `72d2e44c` 做原插件对照，再以新提交实测精简版提示。

使用 `join_table.sh --play`，同一批只换席一次，三局各正常开始一次，程序模拟真人席，只答自己的节点。没有指定牌词或并列名单，没有救场，三局后核对原席和其余五个进程。每局均为 BCS completed 和原裁判 FINISHED。三批的[公开发言、原始票面和交接记录](evidence/stock-votes.json)可用 `python3 -B -S evidence/verify_archive.py` 复核，或下载[观众席](spectator.html)逐轮锁票。

| 版本 | 会话 | 节点 | 原文一致 | 小满身份 | 小满投向 | 卧底 |
| --- | --- | ---: | ---: | --- | --- | ---: |
| G · `789bef31` | 012ddd01 | 28 | 22/22 | 1 号平民 | 2、4 | 2 |
| G | c11bc05d | 15 | 12/12 | 4 号卧底 | 2 | 4 |
| G | 09e8ca6b | 15 | 12/12 | 2 号平民 | 3 | 5 |
| D · `0063a2f3` | 7ed2103b | 15 | 12/12 | 5 号平民 | 4 | 6 |
| D | 894ac2ad | 41 | 32/32 | 5 号卧底 | 3、3（PK）、1 | 5 |
| D | c1516f6a | 15 | 12/12 | 3 号平民 | 2 | 2 |
| B · `9ed2703f` | d883fbf6 | 15 | 12/12 | 3 号平民 | 2 | 6 |
| B | 6fb46957 | 28 | 22/22 | 2 号卧底 | 6、4 | 2 |
| B | df2f0a51 | 15 | 12/12 | 6 号平民 | 2 | 1 |

[G 的运行版本](https://github.com/cai-56/Avernet/tree/789bef31dd988d8dd463a4765ef4084693e96a18)含当时的 BCN 提示与首轮改动。三局合计 58 节点，46 条原文一致，小满 4 次发言均合规，4 张票首稿有效。平民可投命中 1/3。首桌第一轮投中 2 号，第二轮改投了 4 号。第三桌首轮投错。三桌均未触发 PK，旧桌的 PK 单列。

实测后把首轮筛选提取为线上及两种复核共用的函数。对照该提交，52 对构造题及 19 次结算后的投票输入共 123 次，提示、引文内容与归属、候选和两席判断均相同。BCN 对紧邻重复标题的拒绝也在实测后补入。两项当时有回归测试。当前版保留共用筛选和标题检查，已另跑整桌。

D 的三局有 71 个完成节点。小满 4 次发言无违规，5 张票均有引文、有效且首稿通过。接单至交付中位数 2.986 秒。首桌 6 号 OpenClaw 交了 `NO_REPLY`，原裁判计无效票，复核保留该原文。第二桌 2 号、3 号各得两票，自然进入双人 PK。5 号小满未参加辩解，参与复投。复投 3 比 3 仍平，第二轮小满出局。小满是平民且可以投中卧底时，D 命中 1/2，B 命中 0/2。每批分配的角色和题目都不同。

实桌按各自提交运行。D 之后、G 之前的修复只允许 PK 第三稿选择该次请求展示的引文号，拒绝夹带旧引文的 JSON。这三批实桌都没有进入第三稿，修复由独立反例和回归测试覆盖。离线复算依赖已发布的脱敏记录，不能替代对原 BCS 数据的现场核查。

## 默认三局与三人 PK

固定提交 [`9842616d`](https://github.com/cai-56/Avernet/tree/9842616df4926c7b56a95d7c323f9dd7b1e710d7)，原版主持、裁判和其余玩家使用同一套六席部署。一次 `join_table.sh --play` 连续开三个默认会话，模型为 Spark-X2.6。真人席由程序模拟，每桌只发一次开始，之后只答分配给它的节点。开始前固定三局，不指定词、席位、并列或赛果。三桌均双端结算，无救场，终局附件复读一致。恢复后核对原席身份、模型配置和其他五个进程。后续缓存修复在这组测试启动后提交。

| 会话后缀 | 小满 | 用时 | 完成节点 | 逐字一致 | 小满依次投给 | 终局 |
| --- | --- | ---: | ---: | ---: | --- | --- |
| `e74df414` | 2 号 | 308.6 秒 | 15 | 12/12 | 4 | 首轮 4 号卧底出局 |
| `3da67042` | 3 号 | 297.6 秒 | 15 | 12/12 | 5 | 首轮 1 号卧底出局 |
| `0c6c6029` | 5 号 | 863.9 秒 | 55 | 43/43 | 1、4（PK）、2、2 | 第三轮 2 号卧底出局 |

**第三局第一轮**，1、4、5 号各得 2 票。三位并列者发言，六位存活者复投，仍各得 2 票，当轮无人出局。小满的 PK 发言为「握住硬边细修，指尖顿时利落起来」。复投引用 4 号常规轮 E4「一按下去那声，比啥都解压」及 PK 的 E8「脏了水洗一下，晾干又接着用」，交付「我投4号」。两句的归属、顺序和实际票向可复核。模型把它们判为矛盾，读者可自行判断理由是否充分。第二轮 1 号出局，第三轮 2 号出局。

[三局公开记录](evidence/stock-dec15.json)覆盖全部 12 个工作流、85 个完成节点。32 句发言和 35 张票与入账逐字一致。小满 6 次发言均无超字数或泄词记录，6 张票全部有效，0 弃权，0 格式错误。其中 5 票发生模型重试，3 票投中卧底。首桌观察脚本首次读取时缺少原裁判文件，补齐观察环境后从同一桌复查，未重开。每个节点只有一次 BCS 派发。

在仓库根目录运行 `python3 -B -S singlebox/agents/6bots_undercover_game_profile/openai-agents-player/evidence/verify_archive.py`。末段逐轮打印票数、投向、引文和淘汰。复算用公开原句重建两端摘要，调用原裁判解析 35 张票，逐轮重建当时可见的引文编号，用玩家的 [投票规则](ballot.py) 复判 6 次选择。没有附上词牌和身份凭据。泄词判定来自当时的原裁判，离线复核无法再执行这项检查，也无法认证原始日志来源。[先在观众席判断](README.md#先在观众席投一票)

## 投票决策对照

在本目录运行 `python3 -B -S evidence/replay_ballots.py --verify`，只使用标准库。根据[题面](evidence/vote-pairs.jsonl)逐轮交换两位候选的全部发言，重建输入摘要，核对[逐票记录](evidence/vote-results.jsonl)中的引文、作者和实际票面，再计算命中、成对命中和重试。对照目标由出题人事先指定。每题两版相关，不能当成两次独立试验。

**首轮改动 G**　此前 D 向首轮玩家同时展示了座次、自己的发言和跨轮矛盾规则。首轮尚无第二次发言可做前后比对。G 只在普通首轮且至少三位候选已发言时，按描述与自己的词是否相符选出可疑句和对照句。保留原引文编号，排除自己和不可投席，投票校验、跨轮、两席排序及 PK 沿用上版。程序仍不能判断一条少见说法是否符合常识。

新对照使用 `e3f3549e`（D）与 `789bef31`（G）。每个输入各调用一次，按题交错先后手，整批复测时再变换次序。每次重新创建玩家。表内分母是可投票次，重复调用和换座都不增加独立题数。旧题和六桌用于选型。新题由另两位没看过代码的 AI 分别编写，常规新题先测过只差一个换行的草案，挑战题在 G 固定后才打开。

| 离线组名，数字后缀表示批次 | D 命中 | G 命中 | 换座前后都答对 D → G |
| --- | ---: | ---: | ---: |
| `first` 旧首轮 5 题，2 遍 | 6/20 | 8/20 | 1 → 2 |
| `past` 六桌同场 10 票，2 遍 | 3/14 | 8/14 | 不换座 |
| `later` 追加三桌 5 票，1 遍 | 0/2 | 2/2 | 不换座 |
| `recent` 本轮三桌 4 票，1 遍 | 1/3 | 0/3 | 不换座 |
| `new_first` 普通新题 8 题，3 遍 | 46/48 | 43/48 | 22 → 19 |
| `hard` 首轮挑战 10 题，1 遍 | 3/20 | 1/20 | 1 → 0 |
| `new_multi` 新跨轮 2 题，3 遍 | 12/12 | 11/12 | 6 → 5 |
| `mainpk` 旧 PK 4 题，3 遍 | 19/24 | 18/24 | 7 → 8 |
| `new_pk` 新 PK 2 题，3 遍 | 12/12 | 12/12 | 6 → 6 |

- **历史同场**　按终局确认身份后仅取小满自己的词，重建当时公开发言和候选，不传入终局或其他人的牌词。原六桌两遍的首轮可投命中为 2/10 → 7/10，跨轮同为 1/4。另三桌来自 D 的实测。本轮 G 三桌结算后才追加重放，首桌首轮实战投中，重放改投 3 号而未中。保留全部 29 次输入，不能投中卧底的 10 次不计命中率。离线可按会话、轮次、阶段复核当时可见的原话、投向和分母，无法重建未公开的牌词或认证在线请求。
- **PK**　六道题每题交换一次、重复三遍，D 各批 9、11、11 票，G 各批 9、10、11 票。后两批 24 对首次请求体逐字节相同，仍有不同输出。两版均无抽签或弃权。额外请求为 7 → 8 次。没有证明命中率相等。
- **失败与取舍**　G 有时把少见但成立的说法判错。挑战题含日期推算、亲属关系及运动规则，模型还可能受句长影响。两条强调事实错误的探索指令在以上旧首轮各 6/10、挑战题分别 6/20 与 7/20，普通新题均为 16/16。但在六桌上都只有 3/7，未达到事先设定的 4/7。未切换默认指令。探索成绩与表内固定版本分开，不能将最优单项拼成一版。

### 此前的选择过程

**此前采用 D。** 仅 Spark-X2.6 的 Chat Completions 多席或跨轮引文票首稿默认关闭思考，使用独立的语义匹配指令。优先核对同一件事物上不能共存的细节，再比对多数人描述的用途、材质和动作。单轮最多两席时仍做匿名排序。可设 `OPENAI_VOTE_REASONING=provider` 沿用服务的首稿设置。任何版本都只向牌桌发送票面。

| 题组 | 旧版 A 命中 | D 命中 | 两版均对 A → D | 额外请求 A → D | 耗时中位数 A → D |
| --- | ---: | ---: | ---: | ---: | ---: |
| 开发用 12 对 | 24/24 | 24/24 | 12 → 12 | 13 → 0 | 11.17 → 2.34 秒 |
| 独立作者一，6 对 | 6/12 | 9/12 | 1 → 4 | 11 → 0 | 11.64 → 2.29 秒 |
| 独立作者二，8 对 | 7/16 | 5/16 | 1 → 2 | 14 → 0 | 12.96 → 2.30 秒 |
| 跨轮反转，4 对 | 8/8 | 8/8 | 4 → 4 | 6 → 0 | 11.73 → 2.33 秒 |

两名独立出题的 AI 审查者事先未读实现和已有题。A、D 各在 28 个版本投一次，命中 13 和 14 次，交换作者前后都投中的题数从 2/14 到 6/14，两次都投错或未命中的题数也从 3/14 增至 6/14。两组累计追加请求从 25 次降至 0 次，合并耗时中位数从 12.87 秒降至 2.29 秒。A 有一次普通票弃权，按未命中计。其余 55 票均有引文，双方均无抽签、强制投票或报错。D 的 3 个首批失误包括羽毛球两版和交换后的地铁题。第二批 D 少答对两票。作者题参与了选型，仍需新样本验证。水杯、书包两组反转题固定首轮、反转末轮线索，再交换作者。答对反转题不能保证两条引文足以解释判断，程序只能核查归属、轮次和重复。

各方案使用同一模型 Spark-X2.6。每个输入新建玩家，共用客户端，SDK 底层关闭自动重试，按玩家实际请求计时。开发集 A（`8049aa95`）与 B（`9ed2703f`）交错。B 调整引文指令、投票输出预算和私下草稿的校验，23/24，有一次重试。C 使用语义匹配指令，跨轮首稿沿用服务端思考并放宽到 1536 token，24/24，重试 14 次，中位数 24.80 秒。D（`0063a2f3`）与 E（`fbee9415`）分别使用互斥事实和相近事物比对。C、D、E 的开发题另行运行。首批独立题和反转题交错测 A、D 后补跑 E。第二批轮换 A、D、E 的调用顺序，同一题交换后逆序。E 在两批独立题中两版均对 2/14。网络时延和模型采样会变动。

**结算后的同场重放**使用来自 `9842616d` 和 `9ed2703f` 两批默认桌的 10 个投票节点。重建当时公开的发言、候选和小满自己的词，重置玩家后逐票调用，未发送终局身份。两票小满本人是卧底，一次 PK 的卧底不在候选中。仅余 7 票可投中卧底。按下表顺序，A 命中 2/7，D 命中 1/7，E 命中 3/7。E 在这组回放有进步，在独立题上退步。**没有证据表明默认策略提高了实桌胜率。** 牌词不随仓库分发，这部分仅列观察值，不计入离线复算的构造题。

| 会话 | 可投中的卧底 | A 投向 | D 投向 | E 投向 |
| --- | --- | --- | --- | --- |
| e74df414 | 4 | 4 | 4 | 4 |
| 3da67042 | 1 | 5 | 4 | 4 |
| 0c6c6029 | 2、PK 不可投、2、2 | 1、4、4、2 | 3、4、1、4 | 4、4、4、2 |
| d883fbf6 | 6 | 2 | 2 | 2 |
| 6fb46957 | 小满是卧底 | 6、1 | 1、3 | 1、4 |
| df2f0a51 | 1 | 2 | 2 | 1 |

## 原版六席的存档与 PK 复核

在仓库根目录运行 `python3 -B -S singlebox/agents/6bots_undercover_game_profile/openai-agents-player/evidence/verify_archive.py`。它读取[逐节点记录](evidence/stock-archive.json)，其中包含历史桌 `222fddd0` 的原始工作流。可查阅[该批其余历史桌](https://github.com/cai-56/Avernet/blob/8049aa9521f28854f88953762fd61040b8aded3e/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/evidence/grounded-games.json)和[更早的三局观众席](https://github.com/cai-56/Avernet/blob/8049aa9521f28854f88953762fd61040b8aded3e/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/spectator.html)。脚本用仓库内原裁判复判小满票面，再按全席记录重算票数、并列、复投、出局和胜方。只需要 Python 3.10+。

纯文本版 `d0eef893` 共 3 次部署，3 桌开局，3 桌双端结算，共 58 个完成节点。结算桌中小满发言 4 次，存档违规 0 次，有效票 4 张，弃权 0 张，无效票 0 张，救场 0 次。

| 版本 | 尝试 / 开局 / 结算 | 有对照的结算桌 | 小满逐字通过 | 全席原文一致 | 可追踪交接 | 小满原文违规 / 存档违规 | 小满有效票 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 对照 `b2991cf3` | 6 / 4 / 4 | 4 | 3/4 | 52/58 | 58/58 | 0 / 1（共 5 次） | 5 |
| 主持提示 `19185788` | 4 / 4 / 4 | 3 | 2/3 | 67/68 | 68/68 | 0 / 0（共 6 次） | 7 |
| 纯文本 `d0eef893` | 3 / 3 / 3 | 3 | 3/3 | 46/46 | 46/46 | 0 / 0（共 4 次） | 4 |

留有逐字对照的 3 桌中，小满严格复核 3/3 桌通过。全席发言 23/23 条、选票 23/23 张与存档逐字一致。表中最后五列只统计留有逐字对照的结算桌。主持提示版共 4 桌结算、117 个完成节点，小满发言 8 次、0 次存档违规、9 张有效票。主持提示版首桌 `7dd580e1` 的观察器缺少同级原裁判副本。原版终局附件和工作流可确认两轮、28 个完成节点、两张有效票均投给 4 号。玩家记录为两次发言、零次违规。该桌缺少交接原文，未计入逐字对照。

自然 PK 出现在上一版 `19185788` 的 `e2fe1208`。第三轮常规和复投均为 2 比 2，第四轮正常结算。6 号小满依据 3 号的引文完成复投，未参加 PK 发言。纯文本版三桌未触发 PK。

纯文本版三桌按部署顺序为 `1a6b3d54`（小满 6 号，卧底）、`54a89733`（1 号，平民）、`dd72160e`（4 号，平民）。三桌均为平民胜。小满投票从接单到交付分别耗时 13.803、13.102、11.790、6.863 秒。前三张票均有重试。四票有效仅表示裁判收到并计票，不代表都选中了卧底。

这些数据来自不同随机牌局，且有针对 PK 的停止条件，不能据此估算 PK 出现概率或把差异全部归因于提示。

### 主持收件与裁判存档的差异

对照桌 `db1fdb13` 首轮的六份发言都能按各自上游节点在主持收件中找到。小满是 6 号，发言 15 字。主持调用 `speeches-set` 时，把每个座位的值填成含 `player` 和 `text` 的对象。六份对象中的正文均等于对应上游原话。原版 [undercover.py](../referee/skills/undercover-game-referee/scripts/undercover.py) 对座位值执行 `str(value).strip()`，六份结果都与存档一致。小满的存档由此变成 48 字，超过 25 字上限。用临时目录运行 `test_stock_speeches_set_distinguishes_a_text_value_from_a_history_object` 可让原裁判分别保存同一句话的两种输入。

旧版 [OpenClaw BCN 客户端](https://github.com/cai-56/Avernet/blob/9402c59c10aea1a8838387d083203483045b00dc/apps/bcs/crates/plugins/openclaw-channel-bcn/src/delivery-context.ts) 核对本机身份、当前投递、会话与路由后，由[独立的格式提示函数](https://github.com/cai-56/Avernet/blob/9402c59c10aea1a8838387d083203483045b00dc/apps/bcs/crates/plugins/openclaw-channel-bcn/src/undercover-hint.ts)检查原版任务的三个区段及顺序。缺失、重复或错序时不加提示。仅在匹配时，给主持的 `collect`、`tally` 节点加一条固定格式提示。提示中没有任何玩家内容。主持仍自行调用工具。主持脚本、技能、投票意向、BCS 和既有存档保持原样。提示不能保证模型每次都遵循。旧桌 `971da937` 的 13→46 字差异以及历史两张改写票缺少中间参数，具体原因仍未知。

### 第三轮进入 PK 后又平票

主持提示版的 `e2fe1208` 只发一次开始，四轮、10 个工作流、59 个完成节点。前两轮分别淘汰 2 号和 1 号，第三轮剩下 3、4、5、6 号。下表为实际工作流与原裁判入账记录，均与终局附件逐席相符。

| 阶段 | 3 号投给 | 4 号投给 | 5 号投给 | 6 号小满投给 | 处理 |
| --- | --- | --- | --- | --- | --- |
| 第三轮常规 | 5 | 5 | 3 | 3 | 两席各 2 票。3、5 号进入 PK |
| 第三轮复投 | 5 | 5 | 3 | 3 | 再次 2 比 2。无人出局，全员进入第四轮 |
| 第四轮 | 5 | 5 | 4 | 5 | 5 号卧底出局，平民获胜 |

只有 3、5 号参与 PK 发言。四席全部复投。小满的 PK 投递 `vote_6` 记录了重试，随后以 3 号的引文为依据，在 11.426 秒内完成交付。该票由模型选择，没有使用唯一候选直投或抽签。该桌小满的五票均有效，四次发言均未判违规，全席 23 张票逐字一致，发言 20/21 条逐字一致。

唯一发生变化的发言是第三轮小满的 19 字原文。收件保留了首尾各两个星号，入账只保留了 15 字正文。该桌仍记逐字失败。后续 [纯文本版](player.py) 在发言交付前移除单层整句加粗，再按原规则检查泄词、行数、字数。重放本局小满的四份原稿，只有第三轮从 19 字变成 15 字。原局不回填，该重放单独计为离线检查。

实测时主持提示版的本地提交为 `5cdd69c7`。公开提交 [`19185788`](https://github.com/cai-56/Avernet/tree/19185788ada8823182859c8aae4a313122bfdf51) 沿用此 PR 的原署名，已核对两份 Git 源码树均为 `478d16ff9b0c52ed962692f36c162a565ca9b9c2`。纯文本版对应 [`d0eef893`](https://github.com/cai-56/Avernet/tree/d0eef893973eb98cd6dc90bb75b42750992836f2)。

### 历史默认桌的自然并列

在本机 BCS 保存的终局附件中找回了 `222fddd0` 的六席计票。版本 `0ee1e97f`，小满 5 号。四个工作流共 26 个完成节点。按行从左向右读各席的计票目标。

| 阶段 | 1 号 | 2 号 | 3 号 | 4 号 | 5 号小满 | 6 号 | 重算 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 常规 | 3 | 4 | 6 | 6 | 1 | 1 | 1、6 号各 2 票并列，3、4 号各 1 票 |
| PK | 6 | 1 | 6 | 1 | 1 | 1 | 1 号 4 票，6 号 2 票。1 号卧底出局，平民获胜 |

原工作流显示只有 1、6 号做 PK 发言，六席均复投。小满两轮的引文和交付记录都对应 1 号。终局文件摘要以 `839a99e4` 开头，完整 SHA-256 和脱敏票面在 `prior_pk`。本机服务已无法返回这桌的原始节点，只能把附件与当时保存的工作流和小满记录核对。这桌单列，不参与新批次统计。

### 复核范围

三组均使用默认换席 `join_table.sh --play`、原版主持、四个原版 OpenClaw 玩家和 SDK 小满，模型为 Spark-X2.6。每次独立部署，只发一次“开始”，随后只应答分配给真人席的节点。真人席使用既有程序按会话、工作流和节点标识的摘要选择合法目标。没有指定词语、身份、并列名单或人工救场。未邀请真实同学。三组的本地试验计划和原始材料由操作者保存。

- 对照组最多六次。第 4、5 次在开局前分别因版本不符、隔离副本未就绪而中止。主持提示版先跑三次，如未取得小满投过 PK 票的结算局，最多顺延到第六次。首桌缺少逐字对照，从第二桌起补齐观察器的同级裁判副本，至少再运行三次以取得可复核样本。纯文本版在修复整句加粗后，另行固定三次部署。
- 原文一致以去除首尾空白后的字符串为准。按会话、工作流、直接父节点、回合、阶段和派发次数分开核对。另以原版 `check_text` 和 `parse_vote` 复判，泄词作废，仅超长保留票向。计票相同的改写仍记原文差异。
- 重算常规轮最高正票。并列者才参加 PK 发言，全体存活席复投。PK 再平不追加 PK。原裁判会将 PK 淘汰者写回常规轮。仅在常规原票逐席可追溯、未改写、无无效票且与入账计数一致时，才将该并列计入 `natural_pk`。
- 公开数据包含工作流 ID、席号、发言长度、票向及终局附件摘要。后两组有逐字对照的桌另含每个工作流两端的 SHA-256，输入为会话后缀、工作流 ID 和座号到原文的映射组成的 JSON 数组，键排序、紧凑 UTF-8 编码。原始私有文本没有随附，摘要只供比对。离线复算无法独立证明文字来源或重新判定未公开发言是否泄词。自己的桌可按[核对主持收件](README.md#核对主持人实际收到和记下的原文)和[核验终局](README.md#核验自己牌桌的终局)检查原件。

## 同一进程连续两局

另用提交 [`404c6e3a`](https://github.com/cai-56/Avernet/tree/404c6e3a49449087b8381ada04fdab3ff20e9fc0) 固定一次六席部署和两张新会话。使用同一条 `join_table.sh --play` 命令，不在两桌间重启玩家。沿用 Spark-X2.6、原版主持、原裁判和既有真人席应答程序。每局发一次开始，零救场，不设词牌、席位和并列条件。两局结束后恢复原席。两桌都计入，和前面独立部署的三桌分开列出。

| 会话后缀 | 小满身份 | 完成节点 | 全席发言及票面逐字一致 | 小满发言 / 违规 | 小满投给 | 结果 |
| --- | --- | ---: | ---: | ---: | --- | --- |
| `13dc6eb6` | 1 号平民 | 15 | 12/12 | 1 / 0 | 3 号 | 3 号卧底首轮出局 |
| `4c76ea99` | 5 号卧底 | 28 | 22/22 | 2 / 0 | 1 号、2 号 | 第二轮 5 号出局 |

[逐节点记录](evidence/continuous-games.json)共 6 个工作流、43 个完成节点。17 条发言、17 张选票与入账一致。两桌均双端结算并复读终局附件。小满三票均有效且均有重试，分别耗时 11.687、13.515、13.778 秒。两桌都没有触发 PK。赛后另查原席身份和模型设置相同、其余五个进程未变。`verify_archive.py` 输出 `404c6e3a continuous`，检查两桌顺序、各工作流的唯一性、两端摘要、票向、出局和胜方。一次部署来自测试端观测，脱敏数据不能独立证明进程连续运行。

## 真实 BCS 单节点断线

在隔离的本地 BCS 上，测试玩家回到同一会话后，**允许第二次派发的工作流**能否收齐结果。原版裁判的 `NODE_MAX_ATTEMPTS = 1`，节点时限为 420 或 600 秒。此处使用短时限练习节点和只收件、确认的测试主持端。没有修改默认牌桌或向实战注入故障。

| 源码及模型 | 场景 | 观察结果 | 断开至重新连接 | 断开至测试主持收件 |
| --- | --- | --- | --- | --- |
| `9842616d` Spark-X2.6 | 请求发出后断开发言 | 5/5 完成 | 1.007–1.144 秒 | 31.862–35.075 秒 |
| `9842616d` Spark-X2.6 | 请求发出后断开投票 | 5/5 完成 | 1.007–1.025 秒 | 34.121–36.317 秒 |
| `db2c2f60` 本机固定输出 | 无断线、单次派发断线、两次派发断线各一次 | 分别为完成、失败无产物、第二次完成 | — | — |
| `db2c2f60` 本机固定输出 | 新任务派发后送回旧票 | 5/5 仅观察到新票入账 | — | — |

1. 在临时 BCS 上分别用新会话运行 [练习工作流](evidence/live-bcn.yaml)。每次只留 `speak_4` 或 `vote_4`，去掉转移，设为最终输出。沿用 [练习输入](evidence/check_join.py) 的 `INPUT`。测试端绑定该会话的主持，记录每次收件。玩家在本地回环转发器后连接原 BCS。测试用 BCS 可执行文件 SHA-256 为 `b4bf08df5e96000601349ecb36c3d64a37a634a17f135b1d589e445fff0dbdad`。
2. 实模发言、投票交替各五次。每次尝试 30 秒，最多两次。玩家先确认任务，模型请求发出后切断一次玩家连接。十次都观察到同一工作流、同一节点从 `-0` 变为 `-1`，每次共两次模型调用。最终玩家输出与 BCS 节点相同，原裁判复判通过，工作流完成。第二次读取一致，观察窗口内各收到一条包含该输出的同会话 `chat.send`。约一秒的重连不含等待重新派发和生成的时间。
3. 固定输出组每次尝试 6 秒。旧票测试先扣住实际的「我投1号」终帧，断开连接。BCS 发出下一次派发时，先送回旧帧，253–256 毫秒后读取节点，五次均为第二次尝试运行中且产物为空。随后才将新任务交给玩家。两次尝试各发一次终帧，最终两次读取和测试主持唯一回传均只有「我投2号」。该观察不能确定服务端内部如何处置旧帧。
4. 在仓库根目录用 `python3 -B -S singlebox/agents/6bots_undercover_game_profile/openai-agents-player/evidence/verify_recovery.py` 核对 [18 条脱敏记录](evidence/recovery.jsonl)。核对事件顺序、派发编号、时限、收件、复读以及记录摘要。实模原文未公开，票向、判定和匹配来自现场观察。摘要只能检测样本更改，不能认证来源。此命令不联网，不会重做故障注入。

准备阶段另有四次未接主持端的探测，三个节点完成，四个工作流均失败。接入测试主持后四次对照中三个完成，单次派发断线失败。首次实模发言复判时观察器漏传示例词，未获可核验回执。修正测试输入后重新按固定顺序运行上表实模十次。上述准备记录均未计入表内。

## 断线后重投

`04a6c67f` 在上一批实战之后修复断线处理。原实现把未交付的运行记入终态缓存，重连后再次收到同一次投递只确认收到，可能一直没有结果。另有一个窗口，读端已断开、模型刚好返回，写协程会抢在连接清理前交付。

- 终态尚未写出时，服务端明确重投同会话、同 ID、同任务原文才可恢复。只保留摘要和时间等元数据，原时限不延长。旧计算即使晚到也无法投票。
- 终态已经开始写入时，若连接失败，记录 `delivery_unknown`。客户端无法判断对端是否已收件，因此相同 ID 不重写。应按原 BCS 节点核对。另一个尚未写出的排队结果可独立恢复。
- 完成、明确取消和等待重投共用进程内最多 1024 条历史。缓存淘汰或进程重启后不保证去重。这些检查无法证明真实 BCS 会自动重投、自动恢复或在限定时间内完成整局。

后续 `9842616d` 修复了取消通知在发送锁前排队时断线的问题。确切重投或再次取消只能补发未写的取消终态，不会再调用模型。过期重投仍报 `TIMEOUT`。握手遇到 503 可重连，401 停止。独立回归还复现了缓存已满时新近取消可能先被淘汰的问题。`db2c2f60` 在两个取消入口都刷新记录顺序。该版 `test_player.RunTest` 11 项连续 10 轮通过，`test_bcn_websocket` 12 项通过。

此前本地 10 轮独立进程，每轮 8 项测试通过。前四项用内存连接，分别检查首次确认或终态写到一半断开、读端与模型同时就绪、写失败时另一票排队、满缓存中刚取消的任务。后四项经过真实 WebSocket 客户端和本地合成对端，覆盖原时限内重投、先取消、到期后重投、已交付后重投。使用合成模型，不计为真实牌局。已有换席虚拟环境时在仓库根目录复跑一轮。

```bash
runtime=${STANDALONE_OPENCLAW_ROOT:-"$PWD/.standalone-openclaw"}
source "$runtime/undercover-openai-agents/.venv/bin/activate" &&
  cd singlebox/agents/6bots_undercover_game_profile/openai-agents-player &&
  python3 -B -m unittest \
    test_player.RunTest.test_disconnect_during_ack_or_final_never_leaves_an_orphan_writer \
    test_player.RunTest.test_abort_refreshes_the_history_of_an_interrupted_run \
    test_player.RunTest.test_a_failed_write_cannot_consume_the_next_queued_vote \
    test_player.RunTest.test_reader_detects_disconnect_before_a_ready_vote_can_write \
    test_bcn_websocket.WebSocketTest.test_unfinished_vote_can_resume_with_original_deadline \
    test_bcn_websocket.WebSocketTest.test_abort_before_redelivery_prevents_a_second_model_call \
    test_bcn_websocket.WebSocketTest.test_redelivery_cannot_renew_a_lost_deadline \
    test_bcn_websocket.WebSocketTest.test_replayed_run_after_reconnect_does_not_produce_a_vote
```

## 无缓存自助试接

三次均在 WSL 2、Python 3.10.12、OpenClaw 2026.6.1 的隔离桌完成。前两次使用比赛分支原插件（`86252c1e`），第三次使用本版源码插件。六个 Bot 已注册，外部依赖包括已安装的 OpenClaw、已编译的 BCS、CLI 和原插件。每次重新启动六席。表中另计开桌用时，没有把机器、工具链和账号准备算进 30 分钟。

| 玩家版本及回执 | 六席启动 | 命令总耗时 | 引导到首张回执 | 引导到恢复复查 | BCS 练习会话 |
| --- | ---: | ---: | ---: | ---: | ---: |
| [`9402c59c`](evidence/first-use-9402c59c.json) | 17.8 s | 149.092 s | 145.541 s | 149.043 s | 140.282 s |
| [`72d2e44c`](evidence/first-use-72d2e44c.json) | 17.1 s | 157.489 s | 154.218 s | 157.443 s | 12.041 s |
| [`6bab7e72`](evidence/first-use-6bab7e72.json) | 24.7 s | 248.516 s | 244.922 s | 248.428 s | 12.209 s |

**如何复测。** 按公开教程在新的本地运行目录开空闲桌，保留六席正常运行所需的模型配置、身份与 CLI。确认还没有 `undercover-openai-agents` 目录，另开终端，用绝对路径指定原桌的运行目录。首次使用者可按接入说明交互操作。下方只适合自动化，管道输入一行群 ID。

```bash
example=singlebox/agents/6bots_undercover_game_profile/openai-agents-player
runtime=${STANDALONE_OPENCLAW_ROOT:-"$PWD/.standalone-openclaw"}
(
  set -eu
  runtime=$(cd "$runtime" && pwd)
  test ! -e "$runtime/undercover-openai-agents"
  export HOME="$(mktemp -d)"
  export XDG_CACHE_HOME="$HOME/.cache" XDG_CONFIG_HOME="$HOME/.config" npm_config_cache="$HOME/.npm"
  unset PIP_FIND_LINKS PIP_NO_INDEX PIP_EXTRA_INDEX_URL PIP_CACHE_DIR PYTHONPATH VIRTUAL_ENV
  export PIP_CONFIG_FILE=/dev/null PIP_NO_CACHE_DIR=1 PYTHONNOUSERSITE=1
  read -r -p '输入本桌群 ID ' group_id
  printf '%s\n' "$group_id" | bash "$example/join_table.sh" --runtime "$runtime" --first-use
  python3 -B -S "$example/first_use.py" "$runtime/undercover-openai-agents"
)
```

复现前检查 `singlebox/.env.local`。启动脚本会重新读取该文件，里面的离线包目录、缓存配置或相对路径可能覆盖终端设置。新终端需要能访问本桌模型与网络，不要提交本机配置。若切换 HOME 影响本机模型配置，先按[接入笔记](README.md#把小满接到自己的牌桌)配置好牌桌。

**观察结果。** [三次安装与恢复记录](evidence/session-checks.json)均来自新建的 Python 环境，使用空 HOME 与 XDG 缓存目录，禁用 pip 缓存，不使用预下载目录。三次各联网下载 39 个版本锁定的包，0 次读取 pip 缓存，`pip check` 均通过。公共 PyPI 下载链路在先行探测时超时，三次试接使用同一可访问的阿里云 PyPI 镜像。首轮复用本机 OpenClaw 启动器。后两轮改为直接调用已安装的 OpenClaw，避免启动器设置已有 npm 缓存目录。无缓存范围是新玩家的接入过程。

三次均由程序输入群 ID，使用 Spark-X2.6。分别交付 15、15、13 字发言，各 0 次违规、1 张有效票。恢复后复查同一运行的回执一致，六席在线，原小满身份及模型配置相同，其他五个进程号未变。第二、三次本机转发器分别记录一次管道关闭与连接重置，均在回执复查、原席恢复和依赖检查之后。三次均未计入真人试用。`72d2e44c` 把创建练习会话推迟到依赖安装和模型自检成功后，因此 BCS 计时缩短，实际接入仍包含下载和自检。超过 30 分钟的判定继续取本机两套时钟中较长的间隔，并独立检查 BCS 时间。

**先行单局。** `9402c59c` 玩家配比赛分支原插件，单独运行 `ed4ab7ab`，程序填写真人席，无救场，BCS 与裁判均结算。小满 1 次发言无违规、1 票有效，终局复读一致。额外采集器缺一份用于解析的原裁判脚本，无法从该局证明所有席位逐字一致。已补齐并核对脚本文件，未把此局并入后续三桌。

## 自助试接与恢复

在已经注册、六席在线的隔离副本使用 `join_table.sh --first-use`，操作由程序完成。非交互标准输入只提供群 ID，依赖来自本地 wheel 缓存。模型为 Spark-X2.6，使用新建虚拟环境。未由真实新同学试接。

| 提交 | 次数 | 结果 |
| --- | --- | --- |
| `de148f30` | 2 | 使用了错误的主持人字段，两个操作都在选群时被拒绝，未创建练习会话、未换席。第二次记录列群响应的字段结构定位问题 |
| `404c6e3a` | 1 | 从引导到首张回执 25.798 秒，到恢复 29.041 秒，到复查相同回执 29.177 秒。BCS 会话到完成 25.318 秒，14 字发言无违规，票面为「我投2号」 |
| `04a6c67f` | 2 | 首次在恢复和复读后未通过计时校验，保留为失败。复测到复查 28.936 秒，BCS 26.533 秒，[原回执](evidence/first-use-04a6c67f.json) |
| `a5f3daf8` | 1 | 增加本机系统时间后，单调时钟 26.942 秒，系统时间 27.822 秒，采用较长的 **27.822 秒**。BCS 24.417 秒。[双时钟回执](evidence/first-use-a5f3daf8.json) |

本节早期版本共 6 次自动化尝试，3 次通过，3 次未完成验收。计时失败那次的临时目录随隔离实例回收，只能确认 BCS 耗时超出当时的本机区间和容差，无法精确归因。相同代码复测时，外部观测进程记录命令单调耗时 28.978 秒、系统时间差 30.038 秒。两者相差 1.060 秒。新版保留两个时钟各自的检查点，分别验证顺序。两套读数中较长的接入耗时和 BCS 耗时均须在 30 分钟内。

真实 `bcs-cli --json list-groups --all` 的这一组数据使用 `coordinator_bot`。工具同时支持 `driver_bot`，按本机六个身份和角色比对，排除人类参与者。三次通过的练习均为 14 字发言、0 次违规和「我投2号」。命令执行完毕后，测试端独立核对六个 Bot 在线、原小满身份和模型设置相同、另外五个进程号未变。再次从本机 BCS 和日志读取同一运行，结果均与各自保存的回执相同。[首份自动化回执](evidence/first-use-404c6e3a.json)可单独复查。复查不再派发节点。端口检查本身只能证明可连接。

```bash
example=singlebox/agents/6bots_undercover_game_profile/openai-agents-player
python3 -B -S "$example/first_use.py" "$example/evidence"
```

上面的离线命令只统计已留存的通过回执。早期 6 次有 3 份，新增三次无缓存各有 1 份，合计 9 次尝试、6 份通过回执，均为自动化，独立首次为 0。不同版本的合计不代表当前成功率。BCS 从建练习会话到节点完成的时间不得超过本机输入就绪到首次回执的较长区间加 1 秒。这 1 秒用于容纳建会话时间截断至整秒，不延长 30 分钟门槛。记录不含群 ID、对局词、正文和配置。自报的操作类型和是否受助无法由日志核实。运行前阅读、首次搭桌和最后反馈不计入这两段时钟。此前的模拟操作者从桌和群准备好到回执为 9 分 3.800 秒，含搭桌和排障共 41 分 15.496 秒。[此前完整过程](https://github.com/cai-56/Avernet/blob/b14ebe38ed25d6fca3a3925a201754d9a3d9dfe3/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/VALIDATION.zh-CN.md#第二位操作者自己搭建六席)

## 同一版本的原版六席复验

早期玩家 b5d95f28 四桌全部开局，其中三桌双端结算。两桌改写了票面，另有一桌在第三轮计票后停滞，三次发言入账后超长。失败仍列在[四桌逐轮记录与复算方法](https://github.com/cai-56/Avernet/blob/8049aa9521f28854f88953762fd61040b8aded3e/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/VALIDATION.zh-CN.md#同一版本的原版六席复验)。

## 发送拥塞与隔离复测

原版裁判、BCS 服务端和桌上其他玩家均未参与这组故障注入。使用同一套测试文件，分别加载 `25fd9e1d` 和 `b5d95f28` 的玩家运行代码。每行执行十次。表中计数为符合预期的次数，用于定位具体回归，不能换算成线上成功率。

| 场景 | 检查的结果 | 旧版 | 修复后 |
| --- | --- | ---: | ---: |
| 上一个终态正在写入，下一张票已经算完，等到逾期才释放 | 只收到 TIMEOUT，既无票面也无投票依据 | 0/10 | 10/10 |
| 上一个终态正在写入，下一张票在等待期间收到同会话的取消 | 确认取消，只收到 aborted | 0/10 | 10/10 |
| 同样的发送顺序，在期限内释放且不取消 | 收到一次 final 和一份投票依据，原任务重发也不重复交票 | 10/10 | 10/10 |
| PK 模型在收到取消后继续返回，或备用票交付后返回 | 迟到响应不追加投票依据，重发没有第二个终态 | 0/10 | 10/10 |
| 群 ID 与正式会话不一致，随后用相同运行 ID 发正确任务 | 拒绝第一条，模型只收到本桌词，第二条正常交付 | 0/10 | 10/10 |
| 接入自检收到 HTTP 400，服务路径和错误正文均含测试标记 | 能看到状态码，输出中没有路径、正文或测试凭据 | 0/10 | 10/10 |

前三行用可控的发送端暂停第一条写入。初测使用实际时钟，重复测试时有一次在模型启动前已耗尽 120 毫秒预算，未进入指定场景。最终测试在结果排队后单独推进玩家时钟，避免机器负载影响注入时点。第 4、5 行经过本机 WebSocket 和真实玩家入口，替换模型应答。第 6 行启动实际命令行、SDK 和仅返回测试错误的本机 HTTP 服务。旧版第 4 行先在取消分支发现多余记录，该行计数按整项测试计算。

发送锁可用后，玩家才核对剩余时限并确定终态。模型给出的投票依据在写入成功后才进入交付日志。这里验证到开始调用 WebSocket 发送时为止，无法保证网络上已经发出的帧会在期限内抵达 BCS。异常退出、服务端是否计票和整局是否完成仍须分别核对。

从仓库根目录开始。换席脚本已创建 Python 虚拟环境时，运行下列命令复查一轮。前 3 项可单独用 `python3 -S` 运行。要对照旧代码，在单独的旧版目录中使用本次提交的 `test_player.py`、`test_bcn_websocket.py` 和 `test_agents_sdk.py`，保留旧版其余文件和相同依赖。

```bash
runtime=${STANDALONE_OPENCLAW_ROOT:-"$PWD/.standalone-openclaw"}
source "$runtime/undercover-openai-agents/.venv/bin/activate" &&
  cd singlebox/agents/6bots_undercover_game_profile/openai-agents-player &&
  python3 -m unittest \
  test_player.RunTest.test_completed_vote_expires_while_another_frame_is_sending \
  test_player.RunTest.test_abort_overtakes_an_unsent_vote \
  test_player.RunTest.test_queued_vote_sent_once_before_deadline \
  test_bcn_websocket.WebSocketTest.test_reserved_pk_vote_loses_to_abort_and_cannot_be_overwritten \
  test_bcn_websocket.WebSocketTest.test_wrong_group_cannot_consume_a_run_id_or_send_a_word_to_the_model \
  test_agents_sdk.AgentsSDKTest.test_cli_does_not_print_private_model_route_or_echoed_error
```

## 旧版实验索引

[8049aa95 完整快照](https://github.com/cai-56/Avernet/tree/8049aa9521f28854f88953762fd61040b8aded3e/singlebox/agents/6bots_undercover_game_profile/openai-agents-player)同时保留了早期可选主持、原始尝试记录、[历史批次核验脚本](https://github.com/cai-56/Avernet/blob/8049aa9521f28854f88953762fd61040b8aded3e/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/evidence/verify_free_table.py)和原有反例测试。复核此前的直连失败、接入用时或辅助主持时，请在该提交的同一目录运行旧脚本。当前验收使用本页列出的玩家、三局记录及复算工具。

当前目录保留运行、离线复核和自动测试使用的材料。以下旧版记录与当时的原始附件保留在固定提交 [`b14ebe38`](https://github.com/cai-56/Avernet/blob/b14ebe38ed25d6fca3a3925a201754d9a3d9dfe3/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/VALIDATION.zh-CN.md)。各项使用的版本、模型、开局条件与覆盖范围不同，不合并计算。

- [12 月 14 日早期直连牌桌、自检失败和接入练习](https://github.com/cai-56/Avernet/blob/b14ebe38ed25d6fca3a3925a201754d9a3d9dfe3/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/VALIDATION.zh-CN.md#12-月-14-日原版主持实测) · [12 月 13 日投票故障和未完成的牌局](https://github.com/cai-56/Avernet/blob/b14ebe38ed25d6fca3a3925a201754d9a3d9dfe3/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/VALIDATION.zh-CN.md#12-月-13-日复验)
- [模拟操作者的搭桌与首次接入](https://github.com/cai-56/Avernet/blob/b14ebe38ed25d6fca3a3925a201754d9a3d9dfe3/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/VALIDATION.zh-CN.md#首次读说明的模拟新同学) · [原版主持和独立接入](https://github.com/cai-56/Avernet/blob/b14ebe38ed25d6fca3a3925a201754d9a3d9dfe3/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/VALIDATION.zh-CN.md#原版牌桌与独立接入复验)
- [本机模型、原生主持和可选阶段衔接](https://github.com/cai-56/Avernet/blob/b14ebe38ed25d6fca3a3925a201754d9a3d9dfe3/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/VALIDATION.zh-CN.md#原生主持人的发言和计票) · [多次开局失败记录](https://github.com/cai-56/Avernet/blob/b14ebe38ed25d6fca3a3925a201754d9a3d9dfe3/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/VALIDATION.zh-CN.md#牌桌稳定性复验)
- [历史三局与协议测试](https://github.com/cai-56/Avernet/blob/b14ebe38ed25d6fca3a3925a201754d9a3d9dfe3/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/VALIDATION.zh-CN.md#提交验收) · [初版混合实战](https://github.com/cai-56/Avernet/blob/b14ebe38ed25d6fca3a3925a201754d9a3d9dfe3/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/VALIDATION.zh-CN.md#初版的三局混合实战) · [遗言和投票期限](https://github.com/cai-56/Avernet/blob/b14ebe38ed25d6fca3a3925a201754d9a3d9dfe3/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/VALIDATION.zh-CN.md#遗言交付复验)
- 原始来源说明中提到的 [default-game.json](https://github.com/cai-56/Avernet/blob/b14ebe38ed25d6fca3a3925a201754d9a3d9dfe3/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/evidence/default-game.json) 和 [table-stability.json](https://github.com/cai-56/Avernet/blob/b14ebe38ed25d6fca3a3925a201754d9a3d9dfe3/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/evidence/table-stability.json) 也随同该版保留。[全部旧版附件](https://github.com/cai-56/Avernet/tree/b14ebe38ed25d6fca3a3925a201754d9a3d9dfe3/singlebox/agents/6bots_undercover_game_profile/openai-agents-player/evidence)
