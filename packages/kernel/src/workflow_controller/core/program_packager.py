# Copyright (c) 2026 Workflow Controller Contributors
#
# Licensed under the MIT License (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://opensource.org/licenses/MIT
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""工作流应用定义选择规则。"""

from __future__ import annotations

import hashlib
import json
import shutil
from pathlib import Path
from typing import Any

import yaml

_LAYR_CONFIG_NAME = "layr.yaml"


class ProgramPackager:
    """收集定义、伴随文件和组件，按原有相对布局写入目标目录。"""

    def package(self, program: Path, destination: Path) -> Path:
        return _freeze_program_tree(destination, program)


def _find_layr_config(start_dir: Path) -> Path | None:
    """从目录向上逐级找最近的 layr.yaml（与 layr 侧的查找结构一致）。"""
    for cand in (start_dir, *start_dir.parents):
        p = cand / _LAYR_CONFIG_NAME
        if p.is_file():
            return p
    return None


def _copy_md_tree(src: Path, dest: Path) -> None:
    """组件源目录里的 *.md 按源内相对结构拷贝（组件是 md 文件，其余不冻）。"""
    for md in sorted(src.rglob("*.md")):
        if not md.is_file():
            continue
        target = dest / md.relative_to(src)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(md, target)


def _freeze_program_tree(dest: Path, program: Path) -> Path:
    """冻结面树拷贝共享工事：程序目录全树 + 组件面，返回 dest 内入口路径。"""
    manifest = program.parent / "manifest.json"
    # .workflow-controller / .git 永不进冻结面：程序目录在 run 根祖先上时防自递归，
    # 宿主状态与版本库也不是程序资产；manifest.json 不进（vendor 校验路
    # 假设版本目录在仓库三层结构内，见 _freeze_vendor_face）
    shutil.copytree(
        program.parent,
        dest,
        dirs_exist_ok=True,
        ignore=shutil.ignore_patterns(".workflow-controller", ".git", "manifest.json"),
    )
    if manifest.is_file():
        _freeze_vendor_face(manifest, dest)
    else:
        _freeze_scan_face(program.parent, dest)
    return dest / program.name


def _freeze_scan_face(program_dir: Path, dest: Path) -> None:
    """无 manifest 的程序：向上找 layr.yaml，scan 各源目录拷进冻结面。

    源在配置目录内 → 保持相对名落位（examples 的 ./components 原样可用）；
    逃出配置目录或扫描配置目录本身 → 落 _frozen_scan/{i}。yaml 的 scan 路径
    改写为冻结面内相对位置，其余键原样；解析不了就原样拷（装载报错由驱动带出）。
    """
    cfg = _find_layr_config(program_dir)
    if cfg is None:
        return
    raw_text = cfg.read_text(encoding="utf-8")
    try:
        raw = yaml.safe_load(raw_text)
    except yaml.YAMLError:
        shutil.copy2(cfg, dest / _LAYR_CONFIG_NAME)
        return
    if not isinstance(raw, dict) or not isinstance(raw.get("scan"), list):
        shutil.copy2(cfg, dest / _LAYR_CONFIG_NAME)
        return
    base = cfg.parent
    for i, item in enumerate(raw["scan"]):
        if not (isinstance(item, dict) and isinstance(item.get("path"), str)):
            continue
        spath = Path(item["path"]).expanduser()
        src = spath if spath.is_absolute() else base / spath
        if not src.is_dir():
            continue
        if src != base and src.is_relative_to(base):
            rel = src.relative_to(base)
        else:
            rel = Path(f"_frozen_scan/{i}")
        _copy_md_tree(src, dest / rel)
        item["path"] = f"./{rel.as_posix()}"
    (dest / _LAYR_CONFIG_NAME).write_text(
        yaml.safe_dump(raw, sort_keys=False, allow_unicode=True), encoding="utf-8"
    )


def _freeze_vendor_face(manifest_file: Path, dest: Path) -> None:
    """manifest 程序（目录仓库版本目录）的组件面：resolved 记录逐个从仓库
    vendor 区取文件（sha256 核对）落冻结面 components/，并写最小 layr.yaml
    把扫描面指过去。冻结面没有 {root}/programs/{name}/{version} 的三层深度，
    vendor 校验路（parents[2] 找仓库根）在这里走不通——组件改走扫描面。
    """
    try:
        data = json.loads(manifest_file.read_text(encoding="utf-8"))
        resolved = data["resolved"]
    except (OSError, ValueError, KeyError, TypeError) as e:
        raise ValueError(f"manifest.json 读不出解析记录：{manifest_file}（{e}）") from e
    if not isinstance(resolved, list) or not resolved:
        return
    root = manifest_file.parent.parents[2]  # {root}/programs/{name}/{version} → 仓库根
    for rec in resolved:
        _copy_vendor_record(rec, root, dest)
    (dest / _LAYR_CONFIG_NAME).write_text(
        "scan:\n  - { name: vendor, path: ./components }\n", encoding="utf-8"
    )


def _copy_vendor_record(rec: Any, repo_root: Path, dest: Path) -> None:
    """校验并拷贝单条 manifest resolved 组件记录到冻结面 components/ 目录。"""
    if not isinstance(rec, dict):
        raise ValueError(f"manifest resolved 记录不是映射：{rec!r}")
    ref, ver, sha = rec.get("ref"), rec.get("resolved_version"), rec.get("sha256")
    if not (isinstance(ref, str) and isinstance(ver, str) and isinstance(sha, str)):
        raise ValueError(f"manifest resolved 记录缺 ref/resolved_version/sha256：{rec!r}")
    # ref 形如 type/[来源:]名字@版本区间——来源前缀去后按 type/name 落（与
    # 驱动侧 vendor 落位同约定）
    type_part, _, rest = ref.partition("/")
    name_part = rest.rsplit("@", 1)[0].rsplit(":", 1)[-1]
    src = repo_root / "components" / type_part / name_part / f"{ver}.md"
    if not src.is_file():
        raise ValueError(f"vendor 组件缺文件：{src}")
    blob = src.read_bytes()
    if hashlib.sha256(blob).hexdigest() != sha:
        raise ValueError(f"vendor 组件校验不过（sha256 不符）：{src}")
    target = dest / "components" / type_part / name_part / f"{ver}.md"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(blob)
