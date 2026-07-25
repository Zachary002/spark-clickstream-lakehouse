"""Notebook 图表统一样式 / one visual system for every notebook.

调色板经过 CVD(色觉缺陷)与对比度校验(dataviz 六检查):
    - 分类色按固定顺序分配给固定实体(渠道/设备), 绝不循环复用;
    - 数量用单色渐变(蓝), 正负极性用橙/蓝双极+灰中点;
    - 低对比度槽位(aqua/yellow/magenta)出现时必须带直接数值标签。
The categorical palette is CVD- and contrast-validated; hues bind to fixed
entities (channel/device), never cycled; magnitude = one-hue ramp; polarity =
orange/blue poles with a neutral midpoint; low-contrast slots always ship with
direct value labels.
"""

from __future__ import annotations

import warnings
from pathlib import Path

import matplotlib as mpl
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap

# ── 校验过的分类色(浅色底) / validated categorical slots (light surface)
CAT = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4",
       "#008300", "#4a3aa7", "#e34948"]

# 颜色跟实体走, 不跟排名走 / color follows the entity, never its rank
CHANNEL_COLORS = {"organic": CAT[0], "paid_search": CAT[1], "social": CAT[2],
                  "display": CAT[3], "email": CAT[4]}
DEVICE_COLORS = {"mobile": CAT[0], "desktop": CAT[1], "tablet": CAT[2]}
MODEL_COLORS = {"gbt": CAT[0], "lr": CAT[1]}

# 单色蓝渐变(数量) / sequential blue ramp (magnitude)
SEQ_BLUES = ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"]
CMAP_SEQ = LinearSegmentedColormap.from_list("lakehouse_blues", SEQ_BLUES)

# 双极(正负)与中性 / diverging poles & neutrals
POS, NEG, NEUTRAL = "#eb6834", "#2a78d6", "#9a9a97"   # 警示橙 / 基准蓝 / 灰
INK, INK_MUTED = "#33322f", "#75746f"                 # 文字永远用文字色, 不用系列色
SURFACE = "#fcfcfb"

ASSETS = Path(__file__).resolve().parents[2] / "assets"


def apply() -> None:
    """设置全局 rcParams / set global rcParams once per notebook."""
    warnings.filterwarnings("ignore")
    mpl.rcParams.update({
        # 中文字体链: macOS PingFang → Linux Noto → 兜底 / CJK-capable font chain
        "font.sans-serif": ["PingFang SC", "Hiragino Sans GB", "Noto Sans CJK SC",
                            "Arial Unicode MS", "DejaVu Sans"],
        "axes.unicode_minus": False,          # CJK 字体下负号会变方块 / minus-sign fix
        "figure.facecolor": SURFACE,
        "axes.facecolor": SURFACE,
        "savefig.facecolor": SURFACE,
        "figure.dpi": 110,
        "axes.edgecolor": "#d8d7d3",
        "axes.linewidth": 0.8,
        "axes.grid": True,
        "grid.color": "#e6e5e1",              # 网格退后, 数据向前 / recessive grid
        "grid.linewidth": 0.6,
        "axes.axisbelow": True,               # 网格永远画在数据下面
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.titlesize": 12.5,
        "axes.titleweight": "bold",
        "axes.titlecolor": INK,
        "axes.labelcolor": INK_MUTED,
        "xtick.color": INK_MUTED,
        "ytick.color": INK_MUTED,
        "xtick.labelsize": 9.5,
        "ytick.labelsize": 9.5,
        "legend.frameon": False,
        "font.size": 10.5,
    })


def save(fig, name: str) -> None:
    """关键图另存到 assets/(README 引用) / export key figures for the README."""
    ASSETS.mkdir(exist_ok=True)
    fig.savefig(ASSETS / f"{name}.png", bbox_inches="tight", dpi=140)


def endlabel(ax, x, y, text, color=INK, dx=4) -> None:
    """条形端点直接标数 / direct value label at a bar's data end."""
    ax.annotate(text, (x, y), xytext=(dx, 0), textcoords="offset points",
                va="center", fontsize=9, color=color)
