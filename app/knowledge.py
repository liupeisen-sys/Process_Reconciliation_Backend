"""Versioned, tenant-scoped evidence for the reconciliation workflow."""

from dataclasses import dataclass
import re
import unicodedata


@dataclass(frozen=True)
class Rule:
    id: str
    title: str
    excerpt: str
    guidance: str
    aliases: tuple[str, ...]
    tenant: str | None = None
    version: int = 1

    def view(self) -> dict:
        return {
            "id": self.id,
            "version": self.version,
            "title": self.title,
            "excerpt": self.excerpt,
            "guidance": self.guidance,
        }


RULES = (
    Rule(
        "alignment-cost-v1",
        "加权流程对齐与复核阈值",
        "相同事件代价为 0，每个空位代价为 30。替换代价沿用课程原始矩阵。",
        "先核对最小总代价，再看差异列。代价达到任务的复核阈值时，进入人工复核。",
        ("代价", "成本", "评分", "阈值", "最优", "比对", "对齐", "alignment", "cost", "threshold"),
    ),
    Rule(
        "missing-event-v1",
        "观察侧缺少事件",
        "参考侧有事件而观察侧对齐为空位。差异位置采用各自原序列的零起点下标。",
        "按参考下标查审批或过账记录，同时核对源系统是否漏采、迟到或漏处理。",
        ("缺少", "缺失", "缺步", "漏采", "漏处理", "左有右空", "missing", "delete", "deletion"),
    ),
    Rule(
        "extra-event-v1",
        "观察侧多出事件",
        "观察侧有事件而参考侧对齐为空位。重复调用和合理的额外步骤都可能出现这种结果。",
        "按照观察侧下标查操作时间和业务标识，区分重复上报、合法补充与顺序异常。",
        ("多出", "多余", "重复", "新增", "右有左空", "extra", "insert", "insertion"),
    ),
    Rule(
        "event-change-v1",
        "两侧事件发生替换",
        "参考和观察位置均有事件但类型不同。高价替换可能表现为两个空位差异。",
        "检查两侧的事件编码和映射版本。出现不同的最优对齐时先核对总代价。",
        ("替换", "错配", "变更", "不同", "替代", "change", "replace", "replacement", "substitution"),
    ),
    Rule(
        "tenant-a-approval-v1",
        "租户 A 的审批补证",
        "此说明供租户 A 的复核人员使用。审批事件缺失时应记录上游事件的查询结果。",
        "先核对审批系统的事件时间，再决定是否补采。工单由经过授权的复核行为产生。",
        ("租户a", "审批补证", "补采", "approval-a"),
        tenant="tenant-a",
    ),
    Rule(
        "tenant-b-posting-v1",
        "租户 B 的过账复核",
        "此说明供租户 B 的复核人员使用。过账事件重复时应保留差异列和源记录的业务号。",
        "检查失败重试是否复用了同一个请求键，再决定是否进入人工对账。",
        ("租户b", "过账复核", "重复过账", "posting-b"),
        tenant="tenant-b",
    ),
)

_RULE_BY_ID = {rule.id: rule for rule in RULES}
_ASCII_TERM = re.compile(r"[a-z0-9]+(?:[-_][a-z0-9]+)*")
_HAN_RUN = re.compile(r"[\u3400-\u9fff]+")


def _normalize(text: str) -> str:
    return unicodedata.normalize("NFKC", text).casefold().strip()


def _terms(text: str) -> set[str]:
    terms = set(_ASCII_TERM.findall(text))
    for run in _HAN_RUN.findall(text):
        if len(run) == 1:
            terms.add(run)
        else:
            terms.update(run[index:index + 2] for index in range(len(run) - 1))
    return terms


def _is_visible(rule: Rule, tenant: str) -> bool:
    return rule.tenant is None or rule.tenant == tenant


def get_rule(tenant: str, rule_id: str) -> dict | None:
    """Resolve a citation within the same authorized scope as search."""
    rule = _RULE_BY_ID.get(rule_id)
    return rule.view() if rule is not None and _is_visible(rule, tenant) else None


def search(tenant: str, query: str, limit: int = 5) -> list[dict]:
    """Filter rules by tenant, then rank exact IDs, aliases and lexical matches."""
    normalized = _normalize(query)
    terms = _terms(normalized)
    if not terms or limit <= 0:
        return []

    scored = []
    for rule in RULES:
        if not _is_visible(rule, tenant):
            continue

        title = _normalize(rule.title)
        body = _normalize(rule.excerpt + " " + rule.guidance)
        title_hits = len(terms & _terms(title))
        body_hits = len(terms & _terms(body))
        alias_hits = len(terms.intersection(rule.aliases))
        score = (
            1000 * (normalized == rule.id)
            + 40 * (normalized in rule.aliases)
            + 3 * title_hits
            + 5 * alias_hits
            + body_hits
        )
        if score:
            scored.append((-score, rule.id, rule))

    scored.sort()
    return [rule.view() for _, _, rule in scored[:limit]]
