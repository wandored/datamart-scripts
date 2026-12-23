"""Small shared contract for independently executable manual maintenance modules."""

from dataclasses import dataclass, field


@dataclass
class Report:
    key: str
    title: str
    columns: tuple = ()
    rows: list = field(default_factory=list)
    empty_message: str = 'No findings.'
    priority: int = 100
    notes: list = field(default_factory=list)
    action: str = ''


@dataclass
class ModuleResult:
    name: str
    status: str = 'SUCCESS'
    duration_seconds: float = 0.0
    metrics: dict = field(default_factory=dict)
    warnings: list = field(default_factory=list)
    errors: list = field(default_factory=list)
    findings: list = field(default_factory=list)
    # Optional controlled classification; never an exception or diagnostic message.
    outcome_code: str | None = None


@dataclass(frozen=True)
class RunOptions:
    dry_run: bool = False
    validate_schema: bool = False
    allow_large_reduction: bool = False
    budget_year: str | None = None
    verbose: bool = False
    previous_results: dict = field(default_factory=dict)
    current_week: bool = False
    year: int | None = None
    periods: tuple = ()
    week: int | None = None
