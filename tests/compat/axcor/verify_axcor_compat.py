"""Axcor 迁移期只读检查。使用 Python 3.12，无第三方依赖，不加载候选代码。

python3.12 verify_axcor_compat.py /path/to/axcor
同目录的 Axcor-接口冻结基线.json 应来自已审核版本，检查时从不改写。
退出 0 表示所选静态声明无差异，1 表示有变化待复核，2 表示无法完成检查。

只看基线列出的模块导出和类中直接声明的成员，含公开新增项。可追踪内核
源码目录中的显式 from import 转出。纯内部模块、方法体及私有辅助函数可变。
未解析动态导出、继承所得接口、装饰器运行时效果和单独新增的模块。
manifest 逐行比较，忽略空行、整行注释和行尾空白，重排也会提示复核。
类型拼法变化须人工判断；行为、异常、事件顺序和实际 HTTP 路由须另测。
"""

from __future__ import annotations

import argparse
import ast
import difflib
import json
import sys
from pathlib import Path

BASELINE = Path(__file__).with_name("Axcor-接口冻结基线.json")
ROOT = Path("packages/kernel/src")
MANIFEST = Path("packages/kernel/kernel_tests/contract/manifest.yaml")
FUNC = (ast.FunctionDef, ast.AsyncFunctionDef)


def call_kind(node):
    """区分普通函数、协程和生成器，跳过内部函数体的 yield。"""

    def has_yield(item):
        if isinstance(item, (ast.Lambda, ast.ClassDef, *FUNC)):
            return False
        if isinstance(item, (ast.Yield, ast.YieldFrom)):
            return True
        return any(has_yield(sub) for sub in ast.iter_child_nodes(item))

    gen = any(has_yield(statement) for statement in node.body)
    if isinstance(node, ast.AsyncFunctionDef):
        return "async-generator" if gen else "async"
    return "generator" if gen else "sync"


def signature(node):
    """保留参数顺序、默认值、关键字限制、标注、装饰器及调用方式。"""
    deco = "".join("@" + ast.unparse(x) + " " for x in node.decorator_list)
    params = ast.unparse(node.args)
    result = " -> " + ast.unparse(node.returns) if node.returns else ""
    return f"{deco}{call_kind(node)} ({params}){result}"


def assignments(node):
    """取有明确名称的赋值与字段声明。"""
    if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
        return [node.target.id]
    if isinstance(node, ast.Assign):
        return [item.id for item in node.targets if isinstance(item, ast.Name)]
    return []


def class_api(node):
    """单独冻结构造器、方法和数据字段，保留 dataclass 位置参数次序。"""
    head = ast.ClassDef(
        name="API",
        bases=node.bases,
        keywords=node.keywords,
        body=[ast.Pass()],
        decorator_list=node.decorator_list,
        type_params=node.type_params,
    )
    result = {"<class>": ast.unparse(head).split(":\n    pass")[0]}
    fields = []
    for item in node.body:
        if isinstance(item, FUNC):
            if item.name.startswith("_") and item.name != "__init__":
                continue
            key = item.name
            if key in result:
                result[key] += " / " + signature(item)
            else:
                result[key] = signature(item)
        for name in assignments(item):
            if name.startswith("_"):
                continue
            result[name] = ast.unparse(item)
            if isinstance(item, ast.AnnAssign):
                fields.append(name)
    if any("dataclass" in ast.unparse(x) for x in node.decorator_list):
        result["<field_order>"] = ", ".join(fields)
    return result


def module_symbols(source, module):
    """仅解析源码文件，识别本地定义和显式导入的兼容别名。"""
    base = source.joinpath(*module.split("."))
    path = base / "__init__.py" if base.is_dir() else base.with_suffix(".py")
    if not path.is_file():
        return {}
    items = ast.parse(path.read_text(encoding="utf-8"), filename=str(path)).body
    entries = {}
    for node in items:
        if isinstance(node, (*FUNC, ast.ClassDef)):
            entries[node.name] = node
        elif isinstance(node, ast.ImportFrom):
            src = node.module or ""
            if node.level:
                parent = module if base.is_dir() else module.rpartition(".")[0]
                prefix = parent.split(".")[: len(parent.split(".")) + 1 - node.level]
                src = ".".join(prefix + ([src] if src else []))
            if src.startswith("workflow_controller."):
                for item in node.names:
                    entries[item.asname or item.name] = (src, item.name)
        for name in assignments(node):
            entries[name] = node
    return entries


def inspect_exports(root, exports):
    """按旧公开导入路径采集声明，内部实现文件位置不计入输出。"""
    source = root / ROOT
    if not (source / "workflow_controller").is_dir():
        raise ValueError("找不到 packages/kernel/src/workflow_controller，请传入仓库根目录")
    modules = {}
    result = {}
    for module, names in exports.items():
        for name in names:
            key = module + "." + name
            target = (module, name)
            seen = set()
            while isinstance(target, tuple):
                if target in seen:
                    raise ValueError("循环导出 " + key)
                seen.add(target)
                mod, symbol = target
                if mod not in modules:
                    modules[mod] = module_symbols(source, mod)
                target = modules[mod].get(symbol)
            if isinstance(target, ast.ClassDef):
                result[key] = class_api(target)
            elif isinstance(target, FUNC):
                result[key] = {"<function>": signature(target)}
            elif target is not None:
                result[key] = {"<value>": ast.unparse(target)}
    return result


def manifest_rows(root):
    """保留清单中所有非注释声明。实际挂载结果另由仓库测试检查。"""
    text = (root / MANIFEST).read_text(encoding="utf-8")
    return [s.rstrip() for s in text.splitlines() if s.strip() and not s.lstrip().startswith("#")]


def compare(expected, observed, prefix=""):
    """按调用者看到的符号名报告差异，返回差异数量。"""
    changes = 0
    for key in sorted(expected.keys() | observed.keys()):
        name = f"{prefix}.{key}" if prefix else key
        if key not in observed:
            print(f"[-] 缺失或不能静态解析  {name}")
        elif key not in expected:
            print(f"[+] 新增，需评审  {name}  {observed[key]}")
        elif isinstance(expected[key], dict):
            changes += compare(expected[key], observed[key], name)
            continue
        elif expected[key] != observed[key]:
            print(f"[~] 声明变化  {name}\n    基线  {expected[key]}\n    候选  {observed[key]}")
        else:
            continue
        changes += 1
    return changes


def main():
    """只读比较已审核基线与候选源码，改动声明须单独复核。"""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("repo", type=Path, help="Axcor 仓库根目录")
    args = parser.parse_args()
    if sys.version_info[:2] != (3, 12):
        parser.error("请使用 Python 3.12，以保持 AST 格式一致")
    try:
        ref = json.loads(BASELINE.read_text(encoding="utf-8"))
        if ref["format"] != 1 or not ref["exports"] or not ref["manifest"]:
            raise ValueError("基线格式无效")
        symbols = {m + "." + n for m, names in ref["exports"].items() for n in names}
        if symbols != set(ref["declarations"]):
            raise ValueError("基线声明不完整")
        current = inspect_exports(args.repo, ref["exports"])
        manifest = manifest_rows(args.repo)
        print(f"基线 {ref['revision']}，检查 {len(symbols)} 个导出符号和 HTTP/SSE 清单")
        changes = compare(ref["declarations"], current)
        if ref["manifest"] != manifest:
            changes += 1
            print("[~] HTTP/SSE 清单有变化，需评审")
            for line in difflib.unified_diff(
                ref["manifest"], manifest, "baseline", "candidate", n=1, lineterm=""
            ):
                print(line)
    except (OSError, ValueError, SyntaxError, KeyError, TypeError, AttributeError) as exc:
        print(f"检查未完成  {exc}", file=sys.stderr)
        return 2
    if changes:
        print(f"共 {changes} 项差异，需人工复核。未修改基线。")
        return 1
    print("已检查的声明与清单一致。仍需独立运行行为测试。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
