#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["tree-sitter-language-pack>=1.25,<2"]
# ///
"""Outline review: a before/after diff of code outlines, as one HTML page.

Subcommands, run in order (see SKILL.md):

  extract    git range -> review.json. Mechanical: parses both sides of every
             changed file into an outline and diffs the outlines.
  worksheet  review.json -> work/*.md. Lists every node that wants a summary,
             with the diff an agent needs to write it.
  render     review.json + summaries/*.json -> review.html.
"""

import argparse
import dataclasses
import datetime
import difflib
import hashlib
import inspect
import json
import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
WORKTREE = "(worktree)"

# Kinds which are members of a type. They carry no body of their own, are
# never summarized, and are never candidates for move detection.
MEMBER_KINDS = {"field", "variant", "value", "rpc", "use", "embed", "other"}


# ---------------------------------------------------------------------------
# Outline extraction: source text -> [Item]
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class Item:
    kind: str
    name: str
    vis: str  # "pub" | "priv"
    sig: str  # Attributes and header, without doc comments or body.
    doc: str
    body: str  # Text following the signature, or "" for members.
    text: str  # Complete source, from the first doc comment through the end.
    line: int  # 1-based line on which `text` starts.
    at: int  # 1-based line of the signature.
    children: list
    test: bool = False


@dataclasses.dataclass
class Ctx:
    inherit: str | None = None  # Visibility that members inherit from their parent.
    test: bool = False
    in_class: bool = False


class Src:
    def __init__(self, text: str):
        self.b = text.encode()
        self.lines = self.b.split(b"\n")

    def cut(self, start: int, end: int) -> str:
        return self.b[start:end].decode(errors="replace")

    def of(self, node) -> str:
        return self.cut(node.start_byte, node.end_byte)


def end_row(n) -> int:
    # Rust doc comment nodes include their trailing newline.
    row, col = n.end_point.row, n.end_point.column
    return row - 1 if col == 0 and row > n.start_point.row else row


def deindent(text: str, col: int) -> str:
    out = []
    for i, line in enumerate(text.split("\n")):
        k = 0
        while i and k < col and k < len(line) and line[k] in " \t":
            k += 1
        out.append(line[k:])
    return "\n".join(out)


def starts_line(src: Src, n) -> bool:
    return src.lines[n.start_point.row][: n.start_point.column].strip() == b""


def span(src: Src, first, node) -> str:
    row, col = first.start_point.row, first.start_point.column
    if not starts_line(src, first):
        return deindent(src.cut(first.start_byte, node.end_byte), col)
    raw = b"\n".join(src.lines[row : end_row(node) + 1]).decode(errors="replace")
    return deindent("\n" + raw, col)[1:]


def leaf_sig(text: str, limit: int = 8) -> str:
    lines = text.rstrip().split("\n")
    if len(lines) <= limit:
        return "\n".join(lines)
    return "\n".join(lines[: limit - 1]) + "\n…"


def clean_doc(text: str) -> str:
    lines = [
        re.sub(r"^\s*(///?|//!|\*+/|/\*+|\*)\s?", "", line).rstrip()
        for line in text.strip().split("\n")
    ]
    return "\n".join(lines).strip()


def child_of(node, *types):
    for c in node.children:
        if c.type in types:
            return c
    return None


def build(src, kind, name, node, lead, docs, *, vis, body_start=None, sig=None,
          doc=None, children=(), test=False) -> Item:
    """Assemble an Item for `node`, preceded by `lead` attributes and comments."""
    first = lead[0] if lead else node
    doc_ids = {d.id for d in docs}
    if sig is None:
        if body_start is None:
            head = leaf_sig(src.of(node))
        else:
            head = src.cut(node.start_byte, body_start).rstrip()
        sig = deindent(head, node.start_point.column)
    attrs = [
        deindent(src.of(n).rstrip(), n.start_point.column)
        for n in lead
        if n.id not in doc_ids
    ]
    if doc is None:
        doc = clean_doc("\n".join(src.of(d) for d in docs))
    return Item(
        kind=kind,
        name=name,
        vis=vis,
        sig="\n".join(attrs + [sig]),
        doc=doc,
        body=src.cut(body_start, node.end_byte) if body_start is not None else "",
        text=span(src, first, node),
        line=first.start_point.row + 1,
        at=node.start_point.row + 1,
        children=list(children),
        test=test,
    )


def scan(container, src: Src, lang, ctx: Ctx) -> list:
    """Outline the named children of `container`, attaching each run of leading
    comments and attributes to the item which directly follows it."""
    items, lead = [], []
    for n in container.named_children:
        detached = lead and n.start_point.row - end_row(lead[-1]) > 1
        if lang.is_lead(n):
            if not starts_line(src, n):
                continue  # A trailing comment belongs to the line it ends.
            lead = [n] if detached else lead + [n]
            continue
        got = lang.item(n, [] if detached else lead, src, ctx)
        if isinstance(got, list):
            items.extend(got)
        elif got:
            items.append(got)
        lead = []
    return items


class Rust:
    ts = "rust"
    KINDS = {
        "function_item": "fn", "function_signature_item": "fn",
        "struct_item": "struct", "enum_item": "enum", "union_item": "union",
        "trait_item": "trait", "impl_item": "impl", "mod_item": "mod",
        "const_item": "const", "static_item": "static", "type_item": "type",
        "associated_type": "type", "macro_definition": "macro",
        "use_declaration": "use", "field_declaration": "field",
        "enum_variant": "variant", "macro_invocation": "macro!",
    }

    @staticmethod
    def is_doc(n) -> bool:
        return n.type in ("line_comment", "block_comment") and any(
            c.type == "outer_doc_comment_marker" for c in n.children
        )

    @classmethod
    def is_lead(cls, n) -> bool:
        return n.type == "attribute_item" or cls.is_doc(n)

    @classmethod
    def item(cls, n, lead, src, ctx):
        kind = cls.KINDS.get(n.type)
        if not kind:
            return None
        docs = [l for l in lead if cls.is_doc(l)]
        attrs = " ".join(src.of(l) for l in lead if not cls.is_doc(l))
        test = ctx.test or bool(re.search(r"cfg\(test\)|#\[(\w+::)*test\b|rstest", attrs))
        has_vis = child_of(n, "visibility_modifier") is not None
        vis = ctx.inherit or ("pub" if has_vis else "priv")
        name_node = n.child_by_field_name("name")
        name = src.of(name_node) if name_node else ""
        body = n.child_by_field_name("body")
        body_start = body.start_byte if body else None
        children, sig = [], None

        if kind == "use":
            if not has_vis:
                return None
            name, body_start = " ".join(src.of(n.child_by_field_name("argument")).split()), None
        elif kind == "macro!":
            name, body_start, vis = src.of(n.child_by_field_name("macro")) + "!", None, "priv"
        elif kind == "impl":
            name = " ".join(src.cut(n.start_byte, body_start or n.end_byte).split())
            of_trait = n.child_by_field_name("trait") is not None
            if body:
                children = scan(body, src, cls, Ctx("pub" if of_trait else None, test))
            vis = "pub" if of_trait or any(c.vis == "pub" for c in children) else "priv"
        elif kind == "trait":
            children = scan(body, src, cls, Ctx(vis, test)) if body else []
        elif kind == "mod":
            children = scan(body, src, cls, Ctx(None, test)) if body else []
        elif kind in ("struct", "union"):
            if body is not None and body.type == "field_declaration_list":
                children = scan(body, src, cls, Ctx(None, test))
            else:
                body_start = None
        elif kind == "enum":
            children = scan(body, src, cls, Ctx(vis, test)) if body else []
        elif kind in ("const", "static"):
            value = n.child_by_field_name("value")
            if value is not None:
                body_start = value.start_byte
                head = src.cut(n.start_byte, body_start).rstrip().removesuffix("=").rstrip()
                sig = deindent(head, n.start_point.column)
        elif kind == "macro":
            sig = f"macro_rules! {name}"
            vis = "pub" if "macro_export" in attrs else "priv"
            body_start = name_node.end_byte if name_node else None
        elif kind in ("variant", "field", "type"):
            body_start = None

        return build(src, kind, name, n, lead, docs, vis=vis, body_start=body_start,
                     sig=sig, children=children, test=test)


class Go:
    ts = "go"

    @staticmethod
    def is_lead(n) -> bool:
        return n.type == "comment"

    @staticmethod
    def vis(name: str) -> str:
        return "pub" if name[:1].isupper() else "priv"

    @classmethod
    def item(cls, n, lead, src, ctx):
        t = n.type
        test = ctx.test
        if t in ("function_declaration", "method_declaration"):
            name = src.of(n.child_by_field_name("name"))
            vis, kind = cls.vis(name), "fn"
            test = test or name.startswith(("Test", "Benchmark"))
            if t == "method_declaration":
                recv = child_of(n.child_by_field_name("receiver"), "parameter_declaration")
                recv_type = recv.child_by_field_name("type") if recv else None
                name = f"({src.of(recv_type) if recv_type else '?'}) {name}"
            body = n.child_by_field_name("body")
            return build(src, kind, name, n, lead, lead, vis=vis, test=test,
                         body_start=body.start_byte if body else None)
        if t == "type_declaration":
            specs = [c for c in n.named_children if c.type in ("type_spec", "type_alias")]
            if len(specs) == 1:
                return cls.type_spec(specs[0], n, lead, src, ctx)
            return scan(n, src, cls, ctx)
        if t in ("type_spec", "type_alias"):
            return cls.type_spec(n, n, lead, src, ctx)
        if t in ("const_declaration", "var_declaration"):
            kind = t.split("_")[0]
            holder = child_of(n, "var_spec_list", "const_spec_list") or n
            specs = [c for c in holder.named_children if c.type in ("const_spec", "var_spec")]
            if not specs:
                return None
            first = src.of(specs[0].child_by_field_name("name"))
            if len(specs) == 1:
                return build(src, kind, first, n, lead, lead, vis=cls.vis(first), test=test)
            children = scan(holder, src, cls, ctx)
            vis = "pub" if any(c.vis == "pub" for c in children) else "priv"
            return build(src, kind, f"{first} …", n, lead, lead, vis=vis, test=test,
                         sig=f"{kind} (", body_start=specs[0].start_byte, children=children)
        if t in ("const_spec", "var_spec"):
            name = src.of(n.child_by_field_name("name"))
            return build(src, t.split("_")[0], name, n, lead, lead, vis=cls.vis(name), test=test)
        if t == "field_declaration":
            name_node = n.child_by_field_name("name") or n.child_by_field_name("type")
            name = src.of(name_node) if name_node else src.of(n)
            return build(src, "field", name, n, lead, lead, vis=cls.vis(name.lstrip("*")), test=test)
        if t == "method_elem":
            name = src.of(n.child_by_field_name("name"))
            return build(src, "fn", name, n, lead, lead, vis=cls.vis(name), test=test)
        if t == "type_elem":
            return build(src, "embed", src.of(n), n, lead, lead, vis="pub", test=test)
        return None

    @classmethod
    def type_spec(cls, spec, outer, lead, src, ctx):
        name = src.of(spec.child_by_field_name("name"))
        ty = spec.child_by_field_name("type")
        children, body_start, kind = [], None, "type"
        if ty is not None and ty.type == "struct_type":
            fields = child_of(ty, "field_declaration_list")
            if fields is not None:
                kind, body_start = "struct", fields.start_byte
                children = scan(fields, src, cls, ctx)
        elif ty is not None and ty.type == "interface_type":
            brace = child_of(ty, "{")
            if brace is not None:
                kind, body_start = "interface", brace.start_byte
                children = scan(ty, src, cls, ctx)
        return build(src, kind, name, outer, lead, lead, vis=cls.vis(name),
                     body_start=body_start, children=children, test=ctx.test)


class Python:
    ts = "python"

    @staticmethod
    def is_lead(n) -> bool:
        return n.type == "comment"

    @staticmethod
    def vis(name: str) -> str:
        dunder = name.startswith("__") and name.endswith("__")
        return "priv" if name.startswith("_") and not dunder else "pub"

    @staticmethod
    def docstring(body, src) -> str:
        first = body.named_children[0] if body is not None and body.named_children else None
        if first is not None and first.type == "expression_statement" and first.named_children:
            first = first.named_children[0]
        if first is None or first.type != "string":
            return ""
        text = re.sub(r"^[rRbBuUfF]*(\"\"\"|'''|\"|')|(\"\"\"|'''|\"|')$", "", src.of(first))
        return inspect.cleandoc(text)

    @classmethod
    def item(cls, n, lead, src, ctx):
        inner = n
        if n.type == "expression_statement" and n.named_children:
            inner = n.named_children[0]
        if n.type == "decorated_definition":
            inner = n.child_by_field_name("definition")
        if inner.type in ("function_definition", "class_definition"):
            name = src.of(inner.child_by_field_name("name"))
            body = inner.child_by_field_name("body")
            is_class = inner.type == "class_definition"
            test = ctx.test or name.startswith("Test" if is_class else "test_")
            children = scan(body, src, cls, Ctx(None, test, True)) if is_class else []
            return build(src, "class" if is_class else "def", name, n, lead, [],
                         vis=cls.vis(name), body_start=body.start_byte, test=test,
                         doc=cls.docstring(body, src), children=children)
        if inner.type == "assignment":
            left = inner.child_by_field_name("left")
            if left is None or left.type != "identifier":
                return None
            name = src.of(left)
            return build(src, "field" if ctx.in_class else "var", name, n, lead, [],
                         vis=cls.vis(name), doc="", test=ctx.test)
        return None


class Proto:
    ts = "proto"
    KINDS = {
        "message": "message", "enum": "enum", "service": "service", "rpc": "rpc",
        "field": "field", "map_field": "field", "oneof": "oneof",
        "oneof_field": "field", "enum_field": "value", "extend": "extend",
    }

    @staticmethod
    def is_lead(n) -> bool:
        return n.type == "comment"

    @classmethod
    def item(cls, n, lead, src, ctx):
        kind = cls.KINDS.get(n.type)
        if not kind:
            return None
        name_node = child_of(n, "message_name", "enum_name", "service_name", "rpc_name",
                             "identifier", "full_ident")
        name = src.of(name_node) if name_node is not None else ""
        children, body_start = [], None
        if kind in ("message", "enum", "service", "oneof", "extend"):
            body = child_of(n, "message_body", "enum_body") or n
            brace = child_of(body, "{")
            body_start = brace.start_byte if brace is not None else None
            children = scan(body, src, cls, ctx)
        return build(src, kind, name, n, lead, lead, vis="pub", body_start=body_start,
                     children=children)


LANGS = {".rs": Rust, ".go": Go, ".py": Python, ".proto": Proto}
_parsers = {}


def outline(path: str, text: str):
    """Returns (items, residual): the outline of `text`, and the lines which
    belong to no top-level item (imports, module attributes, loose comments)."""
    lang = LANGS[Path(path).suffix]
    if lang.ts not in _parsers:
        from tree_sitter_language_pack import get_parser

        _parsers[lang.ts] = get_parser(lang.ts)
    src = Src(text)
    items = scan(_parsers[lang.ts].parse(src.b).root_node, src, lang, Ctx())
    covered = set()
    for it in items:
        covered.update(range(it.line, it.line + it.text.count("\n") + 1))
    residual = [l for i, l in enumerate(text.split("\n"), 1) if i not in covered and l.strip()]
    return items, "\n".join(residual)


# ---------------------------------------------------------------------------
# Outline diff: ([Item], [Item]) -> node tree
# ---------------------------------------------------------------------------


def digest(*parts: str) -> str:
    h = hashlib.sha1()
    for p in parts:
        h.update(p.encode())
        h.update(b"\0")
    return h.hexdigest()[:12]


def line_diff(before, after, b_line=1, a_line=1, context=3, cap=None) -> dict:
    """A unified diff as hunks of [before_line, after_line, [prefixed lines]]."""
    bl = before.rstrip("\n").split("\n") if before is not None else []
    al = after.rstrip("\n").split("\n") if after is not None else []
    if before is None:
        hunks = [[0, a_line, ["+" + l for l in al]]]
    elif after is None:
        hunks = [[b_line, 0, ["-" + l for l in bl]]]
    else:
        hunks = []
        matcher = difflib.SequenceMatcher(None, bl, al, autojunk=False)
        for group in matcher.get_grouped_opcodes(context):
            lines = []
            for tag, i1, i2, j1, j2 in group:
                if tag == "equal":
                    lines += [" " + l for l in bl[i1:i2]]
                    continue
                lines += ["-" + l for l in bl[i1:i2]]
                lines += ["+" + l for l in al[j1:j2]]
            hunks.append([b_line + group[0][1], a_line + group[0][3], lines])
    out = {
        "h": hunks,
        "add": sum(l[0] == "+" for h in hunks for l in h[2]),
        "del": sum(l[0] == "-" for h in hunks for l in h[2]),
    }
    total = sum(len(h[2]) for h in hunks)
    if cap and total > cap:
        kept, room = [], cap
        for h in hunks:
            if room <= 0:
                break
            kept.append([h[0], h[1], h[2][:room]])
            room -= len(h[2])
        out["h"], out["cut"] = kept, total - cap
    return out


def keyed(items: list) -> dict:
    """Key siblings by name. The nth repeat of a name is suffixed `#n`."""
    out, seen = {}, {}
    for it in items:
        seen[it.name] = seen.get(it.name, 0) + 1
        out[it.name if seen[it.name] == 1 else f"{it.name}#{seen[it.name]}"] = it
    return out


class Moves:
    """Added and removed items of one view, for cross-file move detection."""

    def __init__(self):
        self.added, self.removed = [], []

    def track(self, item: Item, node: dict, path: str, added: bool):
        if item.kind in MEMBER_KINDS or not item.name or item.text.count("\n") < 2:
            return
        (self.added if added else self.removed).append((item, node, path))

    def resolve(self):
        """Re-diff an added item against the removed item of the same kind and
        name, when exactly one of each exists and their text is similar."""
        index = {}
        for side, entries in (("a", self.added), ("d", self.removed)):
            for entry in entries:
                key = (entry[0].kind, entry[0].name)
                index.setdefault(key, {"a": [], "d": []})[side].append(entry)
        pairs = [(v["a"][0], v["d"][0]) for v in index.values() if len(v["a"]) == len(v["d"]) == 1]
        pairs.sort(key=lambda p: p[0][1]["id"].count("::"))

        taken = []
        for (a_item, a_node, a_path), (d_item, d_node, d_path) in pairs:
            # A parent which moved has already carried its children with it.
            if any(n["id"].startswith(t + "::") for t in taken for n in (a_node, d_node)):
                continue
            ratio = difflib.SequenceMatcher(
                None, d_item.text.split("\n"), a_item.text.split("\n"), autojunk=False
            ).ratio()
            if ratio < 0.5:
                continue
            moved = diff_item(d_item, a_item, a_node["id"], a_path, None)
            moved["status"] = "mov"
            moved.setdefault("flags", [])
            moved["from"] = {"id": d_node["id"], "path": d_path}
            a_node.clear()
            a_node.update(moved)
            d_node["to"] = {"id": a_node["id"], "path": a_path}
            d_node.pop("diff", None)
            d_node.pop("children", None)
            taken += [a_node["id"], d_node["id"]]


def diff_item(b: Item | None, a: Item | None, nid: str, path: str, moves: Moves | None) -> dict:
    it = a or b
    n = {"id": nid, "kind": it.kind, "name": it.name, "vis": it.vis, "sig": it.sig}
    # Realigned members (gofmt, rustfmt) differ only in spacing.
    aligned = it.kind in MEMBER_KINDS and b and a and b.text.split() == a.text.split()
    if b and a and (b.text == a.text or aligned):
        return n | {"status": "same", "at": a.at}

    n["hash"] = digest(it.kind, it.name, b.text if b else "", a.text if a else "")
    if it.test:
        n["test"] = True
    if it.doc:
        n["doc"] = it.doc
    if a:
        n["at"] = a.at
    if b:
        n["at0"] = b.at

    flags = []
    if b and a:
        n["status"] = "mod"
        if b.sig.split() != a.sig.split():
            n["sig0"] = b.sig
            flags.append("sig")
        if b.doc != a.doc:
            n["doc0"] = b.doc
            flags.append("doc")
    else:
        n["status"] = "add" if a else "del"
        if moves:
            moves.track(it, n, path, bool(a))

    b_kids, a_kids = (b.children if b else []), (a.children if a else [])
    if b_kids or a_kids:
        n["children"] = diff_items(b_kids, a_kids, nid, path, moves)
        if b and a and any(c["status"] != "same" for c in n["children"]):
            flags.append("body")
    elif not (b and a) or b.body != a.body:
        flags.append("body")
    if b and a and not flags:
        # The change is outside of the signature, doc, and every child.
        flags.append("other")
    if "children" not in n or "other" in flags:
        n["diff"] = line_diff(
            b.text if b else None, a.text if a else None, b.line if b else 0, a.line if a else 0
        )
    if b and a:
        n["flags"] = flags
    return n


def diff_items(before: list, after: list, parent: str, path: str, moves: Moves | None) -> list:
    bk, ak = keyed(before), keyed(after)
    out = [diff_item(bk.get(k), a, f"{parent}::{k}", path, moves) for k, a in ak.items()]
    # Place each removed item after its nearest preceding sibling which survives.
    position = {n["id"]: i for i, n in enumerate(out)}
    anchor, inserts = -1, []
    for k, b in bk.items():
        nid = f"{parent}::{k}"
        if k in ak:
            anchor = position[nid]
            continue
        inserts.append((anchor, diff_item(b, None, nid, path, moves)))
    for anchor, node in reversed(inserts):
        out.insert(anchor + 1, node)
    return out


def finalize(n: dict, in_test: bool = False) -> tuple:
    """Bottom-up: line counts, and whether the node `want`s an agent summary."""
    top_of_test = bool(n.get("test")) and not in_test
    kids = n.get("children") or []
    add = dele = changed = 0
    for c in kids:
        a, d = finalize(c, in_test or bool(n.get("test")))
        add, dele, changed = add + a, dele + d, changed + (c["status"] != "same")
    if "diff" in n:
        add, dele = add + n["diff"]["add"], dele + n["diff"]["del"]
    elif kids:
        sig_lines = n["sig"].count("\n") + 1
        if n["status"] == "add":
            add += sig_lines
        elif n["status"] == "del":
            dele += sig_lines
        elif "sig0" in n:
            add, dele = add + sig_lines, dele + n["sig0"].count("\n") + 1
    status = n["status"]
    if status == "same":
        return 0, 0
    n["add"], n["del"] = add, dele
    if status == "del" or (in_test and not top_of_test):
        want = False
    elif kids:
        # Fields and variants read directly from the outline, and a parent
        # with a single summarized child would only repeat that child.
        live = [c for c in kids if c["status"] != "same"]
        only_members = all(c["kind"] in MEMBER_KINDS for c in live)
        echo = len(live) == 1 and live[0].get("want") and not n.get("sig0")
        want = not echo and (add + dele >= 30 if only_members else changed >= 2 or add + dele >= 12)
    else:
        want = n["kind"] not in MEMBER_KINDS and add + dele >= 6
    if want:
        n["want"] = True
    return add, dele


# ---------------------------------------------------------------------------
# Git: a range -> views of units -> files
# ---------------------------------------------------------------------------


def git(*args: str, check: bool = True) -> str:
    p = subprocess.run(["git", "-c", "core.quotepath=off", *args], capture_output=True)
    if check and p.returncode:
        sys.exit(f"git {' '.join(args)}: {p.stderr.decode().strip()}")
    return p.stdout.decode(errors="replace")


def read(ref: str, path: str) -> str | None:
    """File content at `ref`, or None if it's absent or binary."""
    if ref == WORKTREE:
        try:
            raw = (ROOT / path).read_bytes()
        except OSError:
            return None
    else:
        p = subprocess.run(["git", "show", f"{ref}:{path}"], capture_output=True)
        if p.returncode:
            return None
        raw = p.stdout
    return None if b"\0" in raw[:8000] else raw.decode(errors="replace")


def changed_files(before: str, after: str) -> list:
    """[(status, old_path, new_path, added, deleted)] between two trees."""
    refs = [before] if after == WORKTREE else [before, after]
    names = git("diff", "--name-status", "-M", "-z", *refs).split("\0")
    out, i = {}, 0
    while i < len(names) - 1:
        code = names[i][0]
        if code in "RC":
            out[names[i + 2]] = ["ren" if code == "R" else "add", names[i + 1], names[i + 2], 0, 0]
            i += 3
            continue
        status = {"A": "add", "D": "del"}.get(code, "mod")
        out[names[i + 1]] = [status, names[i + 1], names[i + 1], 0, 0]
        i += 2

    stats = git("diff", "--numstat", "-M", "-z", *refs).split("\0")
    i = 0
    while i < len(stats) - 1:
        add, dele, path = stats[i].split("\t")
        if not path:  # A rename: the old and new paths follow.
            path, i = stats[i + 2], i + 2
        i += 1
        if path in out and add != "-":
            out[path][3:] = [int(add), int(dele)]

    if after == WORKTREE:
        for path in git("ls-files", "-o", "--exclude-standard", "-z").split("\0"):
            text = read(WORKTREE, path) if path else None
            if text is not None:
                out[path] = ["add", path, path, text.count("\n"), 0]
    return [tuple(v) for _, v in sorted(out.items())]


MANIFESTS = {"Cargo.toml": "crate", "pyproject.toml": "python package", "package.json": "npm package"}
_manifests = {}


def manifests(ref: str) -> dict:
    """{directory: unit kind} of every package manifest below the repo root."""
    if ref not in _manifests:
        if ref == WORKTREE:
            listing = git("ls-files") + git("ls-files", "-o", "--exclude-standard")
        else:
            listing = git("ls-tree", "-r", "--name-only", ref)
        found = {}
        for path in listing.split("\n"):
            parent, _, base = path.rpartition("/")
            if base in MANIFESTS and parent:
                found.setdefault(parent, MANIFESTS[base])
        _manifests[ref] = found
    return _manifests[ref]


def unit_of(path: str, dirs: dict) -> tuple:
    parts = path.split("/")[:-1]
    for i in range(len(parts), 0, -1):
        candidate = "/".join(parts[:i])
        if candidate in dirs:
            return candidate, dirs[candidate]
    if path.endswith((".go", ".proto")) and parts:
        return "/".join(parts), "go package"
    return (parts[0], "directory") if parts else ("(root)", "directory")


GENERATED = re.compile(r"(\.pb(\.gw)?\.go|\.serde\.rs|\.lock|go\.sum|flow\.schema\.json)$|(^|/)\.sqlx/")
SNAPSHOT = re.compile(r"\.snap$|(^|/)\.?snapshots/")
TEST = re.compile(r"(^|/)tests?/|_test\.go$|(^|/)test_[^/]*\.py$|_test\.py$")


def file_tags(path: str, text: str) -> list:
    head = text[:600]
    tags = []
    if GENERATED.search(path) or "@generated" in head or "DO NOT EDIT" in head:
        tags.append("generated")
    elif SNAPSHOT.search(path):
        tags.append("snapshot")
    if TEST.search(path):
        tags.append("test")
    return tags


def diff_file(status, old, new, add, dele, before, after, moves) -> dict:
    b_text = read(before, old) if status != "add" else None
    a_text = read(after, new) if status != "del" else None
    tags = file_tags(new, a_text or b_text or "")
    n = {"id": new, "kind": "file", "path": new, "status": status, "add": add, "del": dele,
         "hash": digest(new, b_text or "", a_text or "")}
    if tags:
        n["tags"] = tags
    if status == "ren":
        n["from"] = {"path": old}
    if b_text is None and a_text is None:
        n["tags"] = tags + ["binary"]
        return n
    if "generated" in tags:
        return n

    if Path(new).suffix in LANGS and "snapshot" not in tags:
        n["lang"] = LANGS[Path(new).suffix].ts
        b_items, b_rest = outline(old, b_text) if b_text is not None else ([], "")
        a_items, a_rest = outline(new, a_text) if a_text is not None else ([], "")
        n["children"] = diff_items(b_items, a_items, new, new, moves)
        if b_rest != a_rest:
            n["children"].append({
                "id": f"{new}::(top level)", "kind": "other", "vis": "priv",
                "name": "imports and other top-level lines", "sig": "imports and other top-level lines",
                "status": "mod" if b_rest and a_rest else ("add" if a_rest else "del"),
                "hash": digest(new, b_rest, a_rest), "flags": ["body"],
                "diff": line_diff(b_rest, a_rest, 0, 0, context=1),
            })
    elif b_text != a_text:
        n["diff"] = line_diff(b_text, a_text, cap=400)
    return n


def build_view(vid, kind, label, before, after, extra=None) -> dict:
    moves = Moves()
    dirs = manifests(before) | manifests(after)
    units = {}
    for status, old, new, add, dele in changed_files(before, after):
        path, unit_kind = unit_of(new, dirs)
        unit = units.setdefault(path, {"id": f"unit:{path}", "kind": "unit", "name": path,
                                       "unit": unit_kind, "children": []})
        node = diff_file(status, old, new, add, dele, before, after, moves)
        node["name"] = new[len(path) + 1:] if new.startswith(path + "/") else new
        unit["children"].append(node)
    moves.resolve()

    for unit in units.values():
        for f in unit["children"]:
            for c in f.get("children", []):
                finalize(c, "test" in f.get("tags", []))
            tags = f.get("tags", [])
            if "generated" not in tags and "binary" not in tags and f["add"] + f["del"] >= 3:
                f["want"] = True
        unit["add"] = sum(f["add"] for f in unit["children"])
        unit["del"] = sum(f["del"] for f in unit["children"])
        unit["status"] = "mod"
        unit["hash"] = digest(unit["name"], *[f["hash"] for f in unit["children"]])
        if any(f.get("want") for f in unit["children"]):
            unit["want"] = True

    children = sorted(units.values(), key=lambda u: u["name"])
    view = {"id": vid, "kind": kind, "label": label, "before": before, "after": after,
            "add": sum(u["add"] for u in children), "del": sum(u["del"] for u in children),
            "files": sum(len(u["children"]) for u in children),
            "hash": digest("view", *[u["hash"] for u in children]), "children": children}
    return view | (extra or {})


def walk(node: dict):
    yield node
    for c in node.get("children", []):
        yield from walk(c)


def cmd_extract(args):
    global ROOT
    ROOT = Path(git("rev-parse", "--show-toplevel").strip())

    spec = args.range
    if not spec:
        base_ref = next((r for r in ("origin/master", "master", "origin/main", "main")
                         if not subprocess.run(["git", "rev-parse", "-q", "--verify", r],
                                               capture_output=True).returncode), None)
        if not base_ref:
            sys.exit("no default base branch found: pass an explicit BASE..HEAD range")
        spec = git("merge-base", base_ref, "HEAD").strip() + "..HEAD"
    if ".." not in spec:
        spec = f"{spec}^..{spec}"
    base, head = [git("rev-parse", r or "HEAD").strip() for r in spec.split("..", 1)]

    commits = []
    for line in git("log", "--reverse", "--first-parent", "--format=%H%x1f%an%x1f%aI%x1f%s%x1f%b%x1e",
                    f"{base}..{head}").split("\x1e"):
        if line.strip():
            sha, author, date, subject, body = line.strip("\n").split("\x1f")
            commits.append({"sha": sha, "author": author, "date": date, "subject": subject,
                            "body": body.strip()})
    dirty = args.worktree and bool(git("status", "--porcelain").strip())
    if not commits and not dirty:
        sys.exit(f"nothing to review in {spec}")

    views = []
    steps = len(commits) + dirty
    if steps > 1:
        end = WORKTREE if dirty else head
        label = f"{len(commits)} commits" + (" + working tree" if dirty else "")
        views.append(build_view("range", "range", label, base, end))
    if len(commits) <= args.max_commits:
        for i, c in enumerate(commits, 1):
            views.append(build_view(f"c{i}-{c['sha'][:7]}", "commit", c["subject"],
                                    git("rev-parse", c["sha"] + "^").strip(), c["sha"], c))
    if dirty:
        views.append(build_view("worktree", "worktree", "Uncommitted changes", head, WORKTREE))

    if args.prior:
        # Mark what differs from an earlier generation, over the whole range.
        prior = json.loads(Path(args.prior).read_text())
        old = {n["id"]: n.get("hash") for n in walk(prior["views"][0])}
        for n in walk(views[0]):
            if n.get("hash") and old.get(n["id"]) != n["hash"]:
                n["delta"] = "changed" if n["id"] in old else "new"

    remote = git("remote", "get-url", "origin", check=False).strip()
    repo = re.sub(r"^.*[:/]([^/:]+/[^/]+?)(\.git)?$", r"\1", remote) if remote else ROOT.name
    branch = git("rev-parse", "--abbrev-ref", "HEAD").strip()
    review = {
        "repo": repo, "branch": branch, "base": base, "head": head,
        "title": args.title or (commits[-1]["subject"] if len(commits) == 1 else branch),
        "generated": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "delta": bool(args.prior), "views": views,
    }
    out = Path(args.out or f"target/outline-review/{head[:7]}")
    out.mkdir(parents=True, exist_ok=True)
    (out / "review.json").write_text(json.dumps(review, ensure_ascii=False, separators=(",", ":")))
    print(f"{out}/review.json: {len(views)} views")
    for v in views:
        wants = sum(bool(n.get("want")) for n in walk(v))
        print(f"  {v['id']:<16} {v['files']:>3} files  +{v['add']} -{v['del']}  {wants} summaries wanted")


# ---------------------------------------------------------------------------
# Worksheet: the nodes an agent summarizes
# ---------------------------------------------------------------------------


def load_summaries(out: Path) -> dict:
    merged = {}
    for path in sorted((out / "summaries").glob("*.json")):
        for key, value in json.loads(path.read_text()).items():
            merged[key] = {"summary": value} if isinstance(value, str) else value
    return merged


MARK = {"add": "+", "del": "-", "mod": "~", "mov": ">", "ren": ">", "same": " "}


def fence(diff: dict, limit: int = 250) -> list:
    lines = []
    for b, a, hunk in diff["h"]:
        lines.append(f"@@ -{b} +{a} @@")
        lines += hunk
    if len(lines) > limit:
        lines = lines[:limit] + [f"… {len(lines) - limit} more lines"]
    if diff.get("cut"):
        lines.append(f"… {diff['cut']} more lines")
    return ["```diff", *lines, "```"]


def describe(n: dict) -> str:
    bits = [n["status"]]
    bits += n.get("flags", [])
    if n.get("from"):
        bits.append(f"from {n['from'].get('id') or n['from']['path']}")
    if n.get("to"):
        bits.append(f"moved to {n['to']['id']}")
    bits += n.get("tags", [])
    if n.get("test"):
        bits.append("test")
    return f"[{', '.join(bits)}] +{n.get('add', 0)} -{n.get('del', 0)}"


def listing(n: dict, depth: int, lines: list):
    """One outline line per changed child. A child which has its own entry is
    cited by key; any other carries its diff inline."""
    for c in n.get("children", []):
        if c["status"] == "same":
            continue
        pad = "  " * depth
        label = f"{c['kind']} {c['name']}" if c["kind"] != "file" else c["path"]
        cite = f"  (key={c['hash']})" if c.get("want") else ""
        lines.append(f"{pad}- {MARK[c['status']]} `{label}` {describe(c)}{cite}")
        if c.get("want"):
            continue
        if "diff" in c and "to" not in c:
            lines += [pad + "  " + l for l in fence(c["diff"], 60)]
        listing(c, depth + 1, lines)


def entries(n: dict, have: set, lines: list):
    for c in n.get("children", []):
        entries(c, have, lines)
    if not n.get("want") or n["hash"] in have:
        return
    have.add(n["hash"])
    where = n["id"] if n["kind"] not in ("unit", "file") else n.get("path", n["name"])
    lines += ["", f"## key={n['hash']}", f"{n['kind']} `{where}` {describe(n)}"]
    if n["kind"] not in ("unit", "file"):
        if "sig0" in n:
            lines += ["signature was:", "```", n["sig0"], "```", "signature is:"]
        lines += ["```", n["sig"], "```"]
    if "diff" in n:
        lines += fence(n["diff"])
    listing(n, 0, lines)


def cmd_worksheet(args):
    out = Path(args.out)
    review = json.loads((out / "review.json").read_text())
    summaries = load_summaries(out)
    work = out / "work"
    work.mkdir(exist_ok=True)
    for stale in work.glob("*.md"):
        stale.unlink()

    have = set(summaries)
    by_unit = {}
    for view in review["views"]:
        for unit in view["children"]:
            entries(unit, have, by_unit.setdefault(unit["name"], []))
    for i, (name, lines) in enumerate(sorted(by_unit.items()), 1):
        if not lines:
            continue
        slug = re.sub(r"[^\w]+", "-", name).strip("-")
        path = work / f"{i:02d}-{slug}.md"
        path.write_text(f"# {name}\n" + "\n".join(lines) + "\n")
        print(f"{path}  {len(lines)} lines  {sum(l.startswith('## key=') for l in lines)} entries")

    lines = ["# Views"]
    for view in review["views"]:
        if view["hash"] in have:
            continue
        have.add(view["hash"])
        lines += ["", f"## key={view['hash']}",
                  f"view `{view['id']}`: {view['label']} +{view['add']} -{view['del']}"]
        if view.get("body"):
            lines += ["commit message:", "```", view["subject"], "", view["body"], "```"]
        for unit in view["children"]:
            done = summaries.get(unit["hash"], {}).get("summary", "(not yet summarized)")
            lines.append(f"- `{unit['name']}` +{unit['add']} -{unit['del']}: {done}")
    if len(lines) > 1:
        (work / "00-views.md").write_text("\n".join(lines) + "\n")
        print(f"{work / '00-views.md'}  write these last, once every unit has a summary")


# ---------------------------------------------------------------------------
# Render: review.json + summaries -> one HTML page
# ---------------------------------------------------------------------------


def cmd_render(args):
    out = Path(args.out)
    review = json.loads((out / "review.json").read_text())
    summaries = load_summaries(out)
    missing = 0
    for view in review["views"]:
        for n in walk(view):
            entry = summaries.get(n.get("hash"))
            if not entry:
                missing += bool(n.get("want"))
                continue
            n["s"] = entry["summary"]
            # An agent may amend the mechanical outline. The page marks each
            # amended node with the agent's stated reason.
            if entry.get("patch"):
                n.update(entry["patch"])
                n["amended"] = entry.get("why", "amended by the summarizing agent")
            n.pop("want", None)

    data = json.dumps(review, ensure_ascii=False, separators=(",", ":")).replace("<", "\\u003c")
    title = review["title"].replace("&", "&amp;").replace("<", "&lt;")
    page = (HERE / "template.html").read_text().replace("__TITLE__", title).replace("__REVIEW_JSON__", data)
    if not args.fragment:
        page = ('<!doctype html>\n<html lang="en">\n<meta charset="utf-8">\n'
                '<meta name="viewport" content="width=device-width, initial-scale=1">\n' + page)
    target = Path(args.output) if args.output else out / "review.html"
    target.write_text(page)
    print(f"{target}  {len(page) // 1024} KiB  {missing} wanted summaries missing")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("extract", help="git range -> review.json")
    p.add_argument("range", nargs="?", help="BASE..HEAD, or one commit. Default: merge-base with master..HEAD")
    p.add_argument("--worktree", action="store_true", help="include uncommitted changes as a final step")
    p.add_argument("--out", help="output directory (default target/outline-review/<head>)")
    p.add_argument("--prior", help="an earlier review.json: mark what changed since it was generated")
    p.add_argument("--title")
    p.add_argument("--max-commits", type=int, default=30, help="skip per-commit views beyond this many")
    p.set_defaults(fn=cmd_extract)

    p = sub.add_parser("worksheet", help="list nodes which still want summaries")
    p.add_argument("out")
    p.set_defaults(fn=cmd_worksheet)

    p = sub.add_parser("render", help="review.json + summaries -> review.html")
    p.add_argument("out")
    p.add_argument("-o", "--output")
    p.add_argument("--fragment", action="store_true", help="omit the document preamble, for publishing as an Artifact")
    p.set_defaults(fn=cmd_render)

    args = ap.parse_args()
    args.fn(args)


if __name__ == "__main__":
    main()
