"""Guided, local timing for an existing six-seat Singlebox table."""
import json
from pathlib import Path
import re
import sys
import time
from uuid import uuid4


def notice(message):
    print(message, file=sys.stderr, flush=True)


def ask(prompt, choices=None):
    while True:
        notice(prompt)
        response = sys.stdin.readline()
        if not response:
            raise ValueError("Input ended before the exercise was confirmed.")
        value = response.strip()
        if choices is None or value in choices:
            return choices[value] if choices else value
        notice("请按提示输入选项。")


def safe_receipt(data):
    """Keep only typed public fields. Never export a session, URL, speech, log or exception."""
    if not isinstance(data, dict) or not isinstance(data.get("timing"), dict):
        raise ValueError("Missing timed BCS receipt")
    timing = data["timing"]
    stamps = ("session_created_at_ms", "run_created_at_ms", "run_completed_at_ms")
    start, submitted, end = (timing.get(key) for key in stamps)
    if (any(type(n) is not int for n in (start, submitted, end)) or not 0 < start <= submitted <= end
            or timing.get("elapsed_seconds") != (end - start) / 1000
            or timing.get("within_30_minutes") is not (end - start <= 1_800_000)):
        raise ValueError("Invalid BCS timing")
    run = data.get("run")
    if (not isinstance(run, str) or not re.fullmatch(r"sm-[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", run)
            or type(data.get("speech_chars")) is not int or not 1 <= data["speech_chars"] <= 25
            or type(data.get("sdk_finals")) is not int or data["sdk_finals"] != 2
            or type(data.get("speech_violations")) is not int or data["speech_violations"] != 0
            or data.get("vote") not in ("我投1号", "我投2号", "我弃权")):
        raise ValueError("Unexpected exercise receipt")
    return dict(run=run, sdk_finals=2, speech_chars=data["speech_chars"], speech_violations=0,
                vote=data["vote"], timing={k: timing[k] for k in (*stamps, "elapsed_seconds", "within_30_minutes")})


class Trial:
    def __init__(self):
        self.start = time.monotonic_ns()
        self.phase = "instructions"
        self.report = {"operator": "unconfirmed", "help": "unknown", "complete": False, "elapsed_ms": {}}

    def mark(self, event):
        elapsed = (time.monotonic_ns() - self.start + 999_999) // 1_000_000
        self.report["elapsed_ms"][event] = elapsed
        return elapsed

    def check_table(self, manifest, port_open):
        data = json.loads(manifest.read_text(encoding="utf-8"))
        ports = [data["port_start"] + i * data["port_step"] for i in range(len(data["bots"]))]
        if len(set(ports)) != 6 or not all(port_open(port) for port in ports):
            raise RuntimeError("请先启动原版六席，确认六个本地端口可连接。")
        self.report["six_ports_open"] = True
        self.phase = "create_session"

    def received(self, result):
        self.report["receipt"] = safe_receipt(result)
        self.run = result["run"]
        self.mark("first_receipt")
        self.phase = "restore"
        notice(f"已收到发言和投票回执，正在恢复原席并复查 {self.run}。请等到命令退出。")

    def restored(self):
        self.mark("restored")
        self.phase = "reread"

    def compare(self, repeat):
        if safe_receipt(repeat) != self.report["receipt"]:
            raise ValueError("The reread does not match the live receipt.")
        self.mark("verified")
        self.phase = "feedback"


def guided(practice, runtime, cli):
    directory = runtime / "undercover-openai-agents"
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"first-use-{uuid4().hex}.json"
    trial = Trial()
    report = trial.report
    try:
        notice("计时已开始。请在自己已就绪、没有对局的原版六席牌桌操作。")
        notice("将创建独立练习会话，调用牌桌模型，临时替换小满，发言投票后恢复并复查。")
        notice("不要粘贴密钥。可按 Ctrl-C 退出，失败或中断也会留下本地记录。")
        operators = {"1": "first_self_report", "2": "repeat", "3": "automation"}
        report["operator"] = (ask("1 首次阅读并操作  2 已读过或重试  3 自动化", operators)
                              if sys.stdin.isatty() else "automation")
        value = ask("请粘贴协作群 ID 或本桌完整会话 ID，然后回车开始换席练习。")
        group = value.partition(":")[0]
        if (not group or value.startswith(("-", "sk-")) or value.count(":") > 1 or value.endswith(":")
                or any(c.isspace() or not c.isprintable() or c in "/\\" for c in value)):
            raise ValueError("请从牌桌复制协作群 ID 或完整会话 ID。")
        trial.mark("input_ready")
        trial.phase = "setup"
        practice(None, runtime, cli, table_model=True, group=group, trial=trial)
        if trial.phase != "feedback" or not report.get("six_ports_open"):
            raise RuntimeError("Missing restored-seat reread")
        if report["operator"] != "automation":
            report["help"] = ask("过程中是否接受他人或 AI 指导？1 没有  2 有  3 不确定",
                                 {"1": "none", "2": "assisted", "3": "unknown"})
        else:
            report["help"] = "automated"
        report["complete"] = True
        report["within_30_minutes"] = (report["elapsed_ms"]["verified"] <= 1_800_000
                                        and report["receipt"]["timing"]["within_30_minutes"])
    finally:
        if not report["complete"]:
            report["incomplete_at"] = trial.phase
            trial.mark("stopped")
            if trial.phase in {"handoff", "exercise", "restore"}:
                notice("换席过程中断。请确认原版小满已恢复，再进行下一次操作。")
        with path.open("x", encoding="utf-8") as output:
            json.dump(report, output, ensure_ascii=False, indent=2)
            output.write("\n")
        notice(f"本机记录已保存到 {path}。如需反馈，只分享该 JSON，请勿发送终端日志。")
    notice(f"复查一致。计时至复查完成共 {report['elapsed_ms']['verified'] / 1000:.3f} 秒。")
    print(json.dumps(report, ensure_ascii=False))


def review(record):
    """Recompute timing and classification. A self-report cannot identify its operator."""
    if not isinstance(record, dict) or type(record.get("complete")) is not bool:
        raise ValueError("Expected a first-use record")
    if not record["complete"]:
        return "未完成"
    if "incomplete_at" in record or record.get("six_ports_open") is not True:
        raise ValueError("Missing initial table check or incomplete exercise")
    receipt = safe_receipt(record.get("receipt"))
    clock = record.get("elapsed_ms")
    steps = ("input_ready", "first_receipt", "restored", "verified")
    if not isinstance(clock, dict) or set(clock) != set(steps):
        raise ValueError("Missing timing checkpoints")
    times = [clock[name] for name in steps]
    if any(type(t) is not int or t < 0 for t in times) or times != sorted(times):
        raise ValueError("Timing checkpoints out of order")
    on_time = times[-1] <= 1_800_000 and receipt["timing"]["within_30_minutes"]
    if record.get("within_30_minutes") is not on_time:
        raise ValueError("Inconsistent 30-minute result")
    operator, help_used = record.get("operator"), record.get("help")
    if operator == "automation" and help_used == "automated":
        label = "自动化"
    elif operator in ("first_self_report", "repeat") and help_used in ("none", "assisted", "unknown"):
        label = "首次操作（自报）" if operator == "first_self_report" else "已读或重试"
        label += {"none": "，无指导", "assisted": "，有指导", "unknown": "，指导情况未知"}[help_used]
    else:
        raise ValueError("Inconsistent operator and help fields")
    return f"{label}，复查用时 {times[-1] / 1000:.3f} 秒，{'30 分钟内' if on_time else '超时'}"


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="离线检查本地计时和自报分类。无法核实个人身份或替代 BCS 复查。")
    parser.add_argument("record", type=Path)
    args = parser.parse_args()
    try:
        print(review(json.loads(args.record.read_text(encoding="utf-8"))))
    except (OSError, ValueError) as error:
        parser.error(str(error))
