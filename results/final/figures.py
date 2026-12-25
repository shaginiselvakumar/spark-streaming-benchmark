"""Run after audit.py with matplotlib installed. All coordinates come from the measured CSVs."""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter
import csv
from pathlib import Path
root=Path(__file__).parent
dest=root/"figures"
dest.mkdir(exist_ok=True)
def data(file):
    with (root/file).open() as f:return list(csv.DictReader(f))
ink="#11344A"; teal="#007B72"; blue="#316BBC"; amber="#BA4D22"
plt.rcParams.update({"font.family":"DejaVu Sans","axes.spines.top":False,"axes.spines.right":False,
"axes.spines.left":False,"axes.spines.bottom":False,"text.color":ink,"axes.labelcolor":ink,
"xtick.color":ink,"ytick.color":ink,"font.size":13,"xtick.major.size":0,"ytick.major.size":0})
def save(fig,file):
    fig.tight_layout(pad=.75)
    fig.savefig(dest/(file+".png"),dpi=175,facecolor="white")
    plt.close(fig)
names=["Spark micro-batch","Spark continuous","Flink","Kafka Streams"]
perf=data("tables/performance.csv")
fig,ax=plt.subplots(figsize=(11.5,4.3))
for e,c,m in zip(names,[amber,blue,teal,ink],["s","o","D","^"]):
    a=[r for r in perf if r["workers"]=="1" and r["engine"]==e]
    ax.plot([f'{int(r["target"]):,}' for r in a],[float(r["latency_p99_ms"]) for r in a],lw=2.5,color=c,marker=m,ms=7,label=e)
ax.set_yscale("log");ax.set_yticks([20,50,100,250,500,1000,2000],labels=["20","50","100","250","500","1,000","2,000"])
ax.set_ylim(16,2200);ax.grid(axis="y",color="#D5E2E4");ax.set_axisbelow(True);ax.legend(ncol=4,loc="lower center",bbox_to_anchor=(.5,1),frameon=False,fontsize=12)
ax.set_ylabel("Median p99 (ms, log scale)");ax.set_xlabel("Target events per second",labelpad=9)
save(fig,"latency")
fig,axes=plt.subplots(1,2,figsize=(11.5,3.8))
for ax,field,unit,color in zip(axes,["duplicates","gap_s"],["Repeated records","Output gap (seconds)"],[amber,teal]):
    a=data("tables/recovery.csv"); a.sort(key=lambda r:names.index(r["engine"]))
    vals=[float(r[field]) for r in a]
    ax.barh(range(4),vals,color=color,height=.50)
    ax.set_yticks(range(4),names if ax==axes[0] else [""]*4)
    ax.invert_yaxis();ax.set_xticks([]);ax.set_title(unit,loc="left",fontweight="bold",pad=8,fontsize=14)
    for i,v in enumerate(vals):ax.text(v+max(vals)*.035,i,f"{v:g}" if field=="duplicates" else f"{v:.2f}",va="center",weight="bold")
    ax.set_xlim(0,max(vals)*1.25)
save(fig,"recovery")
a=data("tables/trigger_summary.csv")
fig,axes=plt.subplots(1,2,figsize=(11.5,3.7))
for ax,field,unit,color in zip(axes,["latency_p99_ms","cpu_mean_pct"],["Median p99 (ms)","Median container CPU (%)"],[blue,teal]):
    vals=[float(r[field]) for r in a]
    ax.bar(range(3),vals,width=.55,color=color)
    ax.set_xticks(range(3),["0.5 s","1 s","2 s"]);ax.set_xlabel("Trigger interval")
    ax.set_yticks([]);ax.set_title(unit,weight="bold",fontsize=14)
    ax.set_ylim(0,max(vals)*1.28)
    for i,v in enumerate(vals):ax.text(i,v+max(vals)*.045,f"{v:,.0f}" if field.startswith("latency") else f"{v:.1f}",ha="center",weight="bold")
save(fig,"trigger")
