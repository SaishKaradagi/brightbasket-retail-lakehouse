# Renders a preview of dashboards/brightbasket_sales_delivery.lvdash.json from rebuild_dashboard_data.py output.
# Usage: python scripts/render_dashboard_preview.py <data.json> <output_folder> [light|dark]
import json, sys, textwrap, datetime as dt
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm
from matplotlib.patches import FancyBboxPatch
from matplotlib.ticker import FuncFormatter
for f in fm.findSystemFonts():
    if "Inter" in f: fm.fontManager.addfont(f)
plt.rcParams.update({"font.family": "Inter", "font.size": 10, "axes.edgecolor": "#d9dce1", "axes.labelcolor": "#666666",
                     "xtick.color": "#666666", "ytick.color": "#666666", "axes.spines.top": False, "axes.spines.right": False})
D = json.load(open(sys.argv[1]))
DARK = len(sys.argv) > 3 and sys.argv[3] == "dark"
if DARK:
    BG, CARD, BORDER, TXT, TXT2, GRID = "#111317", "#1b1e23", "#2c3037", "#efefef", "#9c9c9c", "#2a2e35"
    CH = {"Web": "#338ced", "Mobile App": "#e76624", "Marketplace": "#00a888"}
    S1, S2, FIELD, FOOT = "#338ced", "#e76624", "#3a3f47", "#767b84"
else:
    BG, CARD, BORDER, TXT, TXT2, GRID = "#f4f5f7", "#ffffff", "#e3e5e8", "#191919", "#666666", "#eceef1"
    CH = {"Web": "#257de0", "Mobile App": "#f47230", "Marketplace": "#00b894"}
    S1, S2, FIELD, FOOT = "#257de0", "#f47230", "#c9cdd3", "#8a8f98"
plt.rcParams.update({"axes.edgecolor": BORDER, "axes.labelcolor": TXT2, "xtick.color": TXT2, "ytick.color": TXT2,
                     "axes.facecolor": CARD, "text.color": TXT, "legend.labelcolor": TXT})
W = 1600; M = 28; GAP = 16; COLW = (W - 2*M - 5*GAP) / 6; U = 58; TOP = 132

def fig_for(rows):
    H = TOP + rows*U + 70
    fig = plt.figure(figsize=(W/100, H/100), dpi=100); fig.patch.set_facecolor(BG)
    return fig, H
def px(fig, H, x, y, w, h):  # grid -> figure fraction rect
    X = M + x*(COLW+GAP); Y = TOP + y*U; Wd = w*COLW + (w-1)*GAP; Hd = h*U - GAP
    return X, Y, Wd, Hd
def card(fig, H, x, y, w, h, title):
    X, Y, Wd, Hd = px(fig, H, x, y, w, h)
    fig.patches.append(FancyBboxPatch((X/W, 1-(Y+Hd)/H), Wd/W, Hd/H, boxstyle="round,pad=0,rounding_size=0.004",
                       transform=fig.transFigure, fc=CARD, ec=BORDER, lw=1, zorder=-10))
    if title: fig.text((X+16)/W, 1-(Y+22)/H, title, fontsize=11.5, fontweight="semibold", color=TXT, va="center")
    return X, Y, Wd, Hd
def axes_in(fig, H, X, Y, Wd, Hd, l=56, r=18, t=48, b=40):
    return fig.add_axes([(X+l)/W, 1-(Y+Hd-b)/H, (Wd-l-r)/W, (Hd-t-b)/H])
def header(fig, H, active):
    fig.text(M/W, 1-34/H, "BrightBasket_sangamesh", fontsize=19, fontweight="bold", color=TXT, va="center")
    fig.text(M/W, 1-60/H, "Sales and delivery KPIs on bb_sangamesh.gold  ·  AI/BI dashboard", fontsize=10.5, color=TXT2, va="center")
    x = M
    for name in ["Sales overview", "Delivery performance"]:
        t = fig.text(x/W, 1-98/H, name, fontsize=11.5, color=TXT if name == active else TXT2,
                     fontweight="semibold" if name == active else "normal", va="center")
        wpx = len(name)*7.6
        if name == active:
            fig.add_artist(plt.Line2D([x/W, (x+wpx)/W], [1-112/H]*2, color=S1, lw=2.5, transform=fig.transFigure))
        x += wpx + 34
    fig.add_artist(plt.Line2D([M/W, 1-M/W], [1-114/H]*2, color=BORDER, lw=1, transform=fig.transFigure))
def footer(fig, H):
    fig.text(M/W, 22/H, "Rendered from dashboards/brightbasket_sales_delivery.lvdash.json with the project data replayed through the same Silver and Gold logic "
             "(day 3 state). Not a workspace screenshot.", fontsize=8.5, color=FOOT, va="center")
def counter(fig, H, x, y, w, h, title, value):
    X, Y, Wd, Hd = card(fig, H, x, y, w, h, title)
    fig.text((X+16)/W, 1-(Y+Hd*0.66)/H, value, fontsize=26, fontweight="bold", color=TXT, va="center")
def style(ax):
    ax.grid(axis="y", color=GRID, lw=0.8); ax.set_axisbelow(True); ax.tick_params(length=0, pad=7)
    ax.spines["left"].set_visible(False)
money = FuncFormatter(lambda v, _: f"${v/1000:g}K" if v >= 1000 else f"${v:,.0f}")
def table(fig, H, X, Y, Wd, Hd, cols, rows, aligns, widths):
    y0 = Y + 50; rh = min(27, (Hd-60)/ (len(rows)+1))
    xs = [X+16]; 
    for w_ in widths[:-1]: xs.append(xs[-1] + w_*(Wd-32))
    for i, c in enumerate(cols):
        xx = xs[i] + (widths[i]*(Wd-32)-12 if aligns[i] == "r" else 0)
        fig.text(xx/W, 1-y0/H, c, fontsize=9.5, color=TXT2, fontweight="semibold", va="center", ha="right" if aligns[i]=="r" else "left")
    fig.add_artist(plt.Line2D([(X+16)/W, (X+Wd-16)/W], [1-(y0+rh/2)/H]*2, color=BORDER, lw=1, transform=fig.transFigure))
    for r_, row in enumerate(rows):
        yy = y0 + (r_+1)*rh
        for i, v in enumerate(row):
            xx = xs[i] + (widths[i]*(Wd-32)-12 if aligns[i] == "r" else 0)
            fig.text(xx/W, 1-yy/H, v, fontsize=9.5, color=TXT, va="center", ha="right" if aligns[i]=="r" else "left")
        if r_ < len(rows)-1:
            fig.add_artist(plt.Line2D([(X+16)/W, (X+Wd-16)/W], [1-(yy+rh/2)/H]*2, color=GRID, lw=0.8, transform=fig.transFigure))

# ---------------- Page 1
fig, H = fig_for(15); header(fig, H, "Sales overview")
for i, (t, v) in enumerate([("Date", "Oct 1 – Oct 31, 2026"), ("Channel", "All"), ("Segment", "All")]):
    X, Y, Wd, Hd = px(fig, H, 2*i, 0, 2, 1)
    fig.text((X)/W, 1-(Y+8)/H, t, fontsize=9.5, color=TXT2, va="center", fontweight="semibold")
    fig.patches.append(FancyBboxPatch((X/W, 1-(Y+Hd)/H), Wd/W, (Hd-20)/H, boxstyle="round,pad=0,rounding_size=0.003",
                       transform=fig.transFigure, fc=CARD, ec=FIELD, lw=1, zorder=-10))
    fig.text((X+12)/W, 1-(Y+20+(Hd-20)/2)/H, v, fontsize=10.5, color=TXT, va="center")
    fig.text((X+Wd-14)/W, 1-(Y+20+(Hd-20)/2)/H, "v", fontsize=10, color=TXT2, va="center", ha="right")
c = D["counters"]
for i, (t, v) in enumerate([("Total revenue", f"${c['revenue']:,.2f}"), ("Orders", f"{c['orders']:,}"), ("Avg order value", f"${c['aov']:.2f}"),
                            ("Margin %", f"{c['margin_pct']}%"), ("Units sold", f"{c['units']:,}"), ("Total margin", f"${c['margin']:,.2f}")]):
    counter(fig, H, i, 1, 1, 2, t, v)
# line
X, Y, Wd, Hd = card(fig, H, 0, 3, 4, 6, "Daily revenue by channel")
ax = axes_in(fig, H, X, Y, Wd, Hd, l=60, t=70, b=40)
days = sorted(set(r[0] for r in D["daily"])); dd = [dt.date.fromisoformat(d) for d in days]
for ch in ["Web", "Mobile App", "Marketplace"]:
    m = {r[0]: r[2] for r in D["daily"] if r[1] == ch}
    ax.plot(dd, [m.get(d, 0) for d in days], color=CH[ch], lw=2, label=ch)
style(ax); ax.yaxis.set_major_formatter(money); ax.set_xlim(dd[0], dd[-1]); ax.set_ylim(0)
import matplotlib.dates as md; ax.xaxis.set_major_formatter(md.DateFormatter("%b %d")); ax.xaxis.set_major_locator(md.DayLocator(bymonthday=[1,6,11,16,21,26,31]))
ax.legend(loc="lower left", bbox_to_anchor=(0, 1.01), ncol=3, frameon=False, fontsize=9.5, handlelength=1.4)
# pie
X, Y, Wd, Hd = card(fig, H, 4, 3, 2, 6, "Revenue share by channel")
ax = fig.add_axes([(X+20)/W, 1-(Y+Hd-20)/H, (Wd-40)/W, (Hd-70)/H])
chs = ["Web", "Mobile App", "Marketplace"]; vals = [D["channel"][k] for k in chs]
ax.pie(vals, colors=[CH[k] for k in chs], startangle=90, counterclock=False, wedgeprops=dict(width=1, edgecolor=CARD, linewidth=2),
       labels=[f"{k}\n{v/sum(vals)*100:.1f}%" for k, v in zip(chs, vals)], labeldistance=1.16, textprops=dict(fontsize=9.5, color=TXT))
ax.set_aspect("equal")
# category bars
X, Y, Wd, Hd = card(fig, H, 0, 9, 3, 6, "Revenue and margin by category")
ax = axes_in(fig, H, X, Y, Wd, Hd, l=60, t=70, b=56)
cats = sorted(D["category"], key=lambda r: -r[1]); import numpy as np; xi = np.arange(len(cats)); bw = 0.36
ax.bar(xi-bw/2-0.01, [r[1] for r in cats], bw, color=S1, label="Revenue"); ax.bar(xi+bw/2+0.01, [r[2] for r in cats], bw, color=S2, label="Margin")
ax.set_xticks(xi, ["\n".join(textwrap.wrap(r[0], 13)) for r in cats], fontsize=8.8); style(ax); ax.yaxis.set_major_formatter(money)
ax.legend(loc="lower left", bbox_to_anchor=(0, 1.01), ncol=2, frameon=False, fontsize=9.5, handlelength=1.2)
# top10
X, Y, Wd, Hd = card(fig, H, 3, 9, 3, 6, "Top 10 customers by revenue")
table(fig, H, X, Y, Wd, Hd, ["Customer", "Segment", "Orders", "Revenue"],
      [[r[0], r[1], f"{r[2]:,}", f"${r[3]:,.2f}"] for r in D["top10"]], "llrr", [0.34, 0.28, 0.14, 0.24])
footer(fig, H); fig.savefig(f"{sys.argv[2]}/dashboard_sales_overview.png", facecolor=BG); plt.close(fig)

# ---------------- Page 2
fig, H = fig_for(16); header(fig, H, "Delivery performance")
dlv = D["delivery"]
for i, (t, v) in enumerate([("On-time delivery % (all carriers)", f"{dlv['on_time_pct']}%"), ("Delivered shipments", f"{dlv['delivered']:,}"),
                            ("Avg transit days", f"{dlv['avg_transit']:.2f}")]):
    counter(fig, H, 2*i, 0, 2, 2, t, v)
kpi = sorted(D["kpi"], key=lambda r: -r["on_time_pct"])
X, Y, Wd, Hd = card(fig, H, 0, 2, 3, 6, "On-time % by carrier")
ax = axes_in(fig, H, X, Y, Wd, Hd, l=56, t=60, b=56)
b = ax.bar(range(len(kpi)), [r["on_time_pct"] for r in kpi], 0.6, color=S1)
ax.bar_label(b, labels=[f"{r['on_time_pct']}%" for r in kpi], padding=3, fontsize=9.5, color=TXT)
ax.set_xticks(range(len(kpi)), ["\n".join(textwrap.wrap(r["carrier_name"], 14)) for r in kpi], fontsize=8.8); style(ax)
ax.set_ylim(0, 105); ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}%"))
tr = sorted(D["transitions"], key=lambda r: -r["transitions"])
X, Y, Wd, Hd = card(fig, H, 3, 2, 3, 6, "Order status transitions")
ax = axes_in(fig, H, X, Y, Wd, Hd, l=56, t=60, b=56)
b = ax.bar(range(len(tr)), [r["transitions"] for r in tr], 0.6, color=S1)
ax.bar_label(b, padding=3, fontsize=9.5, color=TXT)
ax.set_xticks(range(len(tr)), [f"{r['from_status']} ->\n{r['to_status']}" for r in tr], fontsize=8.8); style(ax); ax.set_ylim(0, max(r["transitions"] for r in tr)*1.15)
X, Y, Wd, Hd = card(fig, H, 0, 8, 6, 4, "Carrier KPI table")
table(fig, H, X, Y, Wd, Hd, ["Carrier ID", "Carrier", "Service level", "SLA days", "Shipments", "Delivered", "On time", "On-time %", "Avg transit days"],
      [[r["carrier_id"], r["carrier_name"], r["service_level"], str(r["sla_days"]), f"{r['shipments']:,}", f"{r['delivered']:,}", f"{r['delivered_on_time']:,}",
        f"{r['on_time_pct']}", f"{r['avg_transit_days']:.2f}"] for r in sorted(D["kpi"], key=lambda r: r["carrier_id"])],
      "lllrrrrrr", [0.09, 0.2, 0.12, 0.08, 0.1, 0.1, 0.09, 0.1, 0.12])
X, Y, Wd, Hd = card(fig, H, 0, 12, 6, 4, "Order status transitions (detail)")
table(fig, H, X, Y, Wd, Hd, ["From", "To", "Transitions"], [[r["from_status"], r["to_status"], str(r["transitions"])] for r in tr], "llr", [0.3, 0.3, 0.4])
footer(fig, H); fig.savefig(f"{sys.argv[2]}/dashboard_delivery_performance.png", facecolor=BG); plt.close(fig)
print("ok")
