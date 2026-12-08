"""Original input values shared by quoting regression tests."""

IDENTIFIERS = [
    "plain",
    "a`b",
    "`edge`",
    "a``b",
    "a'b,c",
    'a"b',
    "a.b",
    "with space",
    "MiXeD",
    "café😀",
]
TEXT_VALUES = [
    "",
    "plain",
    "customer's, order",
    'say "hello"',
    "a`b",
    r"C:\new\table",
    r"\n\t",
    "\n\t",
    "backslash\\'quote",
    "two\\\\'quote",
    "café😀",
    "); -- literal",
]
PARTITION_REFERENCES = ["`a``b`", "`a.b`", "a.b", "`a,b`", "`a(b)`", "`MiXeD`", "`café😀`"]
