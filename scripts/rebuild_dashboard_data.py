# Replays the day-1, day-2 and day-3 loads with the same Silver and Gold rules as the notebooks
# and writes the figures the AI/BI dashboard shows.
# Usage: python scripts/rebuild_dashboard_data.py <landing_folder> <output.json>
import json, sys, pandas as pd
from decimal import Decimal, ROUND_HALF_UP
L = sys.argv[1]
def rj(p): return pd.read_json(p, lines=True, dtype=False)
D = lambda x: Decimal(str(x))
q2 = lambda d: d.quantize(Decimal("0.01"), ROUND_HALF_UP)

carriers = pd.read_csv(f"{L}/carriers/carriers.csv")
cust = pd.read_csv(f"{L}/customers/customers_20261001.csv", dtype=str)
for c in cust: cust[c] = cust[c].str.strip()
cust["full_name"] = cust.first_name.str.title() + " " + cust.last_name.str.title()
cust = cust.drop_duplicates("customer_id", keep="last")

prod_files = [("products_20261001.csv", f"{L}/products/products_20261001.csv"),
              ("products_20261031.csv", f"{L}/day3_drop/products/products_20261031.csv")]
order_files = [f"{L}/orders/orders_20261028.json", f"{L}/day2_drop/orders/orders_20261030.json", f"{L}/day3_drop/orders/orders_20261031.json"]
ship_files  = [f"{L}/shipments_cdc/shipments_cdc_20261028.json", f"{L}/day2_drop/shipments_cdc/shipments_cdc_20261030.json", f"{L}/day3_drop/shipments_cdc/shipments_cdc_20261031.json"]
VALID = {"PLACED","PAID","SHIPPED","DELIVERED","CANCELLED","RETURNED"}

bronze = []; orders = {}; items = {}; transitions = []; snapshots = {}
for day, f in enumerate(order_files, 1):
    b = rj(f); b["ing"] = day; bronze.append(b)
    allb = pd.concat(bronze).sort_values(["updated_at", "ing"], ascending=False)
    latest = allb.drop_duplicates("order_id")
    ins = upd = 0
    for r in latest.itertuples():
        bad = (r.customer_id is None or pd.isna(r.customer_id)) or r.order_status not in VALID or any(i["quantity"] <= 0 for i in r.items)
        if bad: continue
        t = orders.get(r.order_id)
        row = dict(order_id=r.order_id, customer_id=r.customer_id, order_date=str(r.order_ts)[:10], order_status=r.order_status,
                   channel=r.channel, payment_method=r.payment_method, shipping_state=r.shipping_state, updated_at=str(r.updated_at))
        if t is None: orders[r.order_id] = row; ins += 1
        elif row["updated_at"] > t["updated_at"]:
            if t["order_status"] != row["order_status"]: transitions.append((t["order_status"], row["order_status"]))
            orders[r.order_id] = row; upd += 1
        for n, it in enumerate(r.items, 1):
            items.setdefault((r.order_id, n), dict(order_id=r.order_id, line_no=n, product_id=it["product_id"], quantity=int(it["quantity"]),
                                                   line_amount=q2(D(it["quantity"]) * D(it["unit_price"]))))
    print("   transitions so far:", pd.Series(transitions).value_counts().to_dict()) if transitions else None
    print(f"day {day}: bronze={len(allb)} merge inserted={ins} updated={upd} silver_orders={len(orders)} order_items={len(items)}")
    # products available as of this day (day-3 catalog lands with day 3)
    pf = [pd.read_csv(p, dtype=str) for name, p in prod_files[: (2 if day == 3 else 1)]]
    prods = pd.concat(pf).drop_duplicates("product_id", keep="last").set_index("product_id")
    fact = []
    for it in items.values():
        o = orders[it["order_id"]]
        if o["order_status"] in ("CANCELLED", "RETURNED"): continue
        cost = q2(D(it["quantity"]) * D(prods.loc[it["product_id"], "unit_cost"]))
        fact.append({**it, **o, "revenue": it["line_amount"], "cost": cost, "margin": it["line_amount"] - cost})
    snapshots[day] = (pd.DataFrame(fact), prods)

fact, prods = snapshots[3]
rev = sum(fact.revenue); mar = sum(fact.margin)
for d in (2, 3):
    f, _ = snapshots[d]; print(f"after day {d}: fact rows={len(f)} revenue={sum(f.revenue)} orders={f.order_id.nunique()} margin%={float(100*sum(f.margin)/sum(f.revenue)):.1f}")

# shipments (pipeline)
ev = pd.concat([rj(f) for f in ship_files])
print("cdc events", len(ev))
ev = ev[ev.shipment_id.notna() & ev.operation.isin(["INSERT","UPDATE","DELETE"])]
print("cdc clean", len(ev))
cur = ev.sort_values("sequence_num").drop_duplicates("shipment_id", keep="last")
cur = cur[cur.operation != "DELETE"]
print("shipments scd1", len(cur))
cur = cur.merge(carriers, on="carrier_id")
dl = cur[cur.delivered_ts.notna()].copy()
dl["ddate"] = pd.to_datetime(dl.delivered_ts).dt.date; dl["pdate"] = pd.to_datetime(dl.promised_date).dt.date
dl["ontime"] = dl.ddate <= dl.pdate
dl["transit"] = (pd.to_datetime(dl.delivered_ts).dt.normalize() - pd.to_datetime(dl.shipped_ts).dt.normalize()).dt.days
kpi = cur.groupby(["carrier_id","carrier_name","service_level","sla_days"]).shipment_id.count().rename("shipments").reset_index()
g = dl.groupby("carrier_id").agg(delivered=("ontime","size"), delivered_on_time=("ontime","sum"), avg_transit_days=("transit","mean")).reset_index()
kpi = kpi.merge(g, on="carrier_id"); kpi["on_time_pct"] = (100*kpi.delivered_on_time/kpi.delivered).round(1); kpi["avg_transit_days"] = kpi.avg_transit_days.round(2)
print(kpi.to_string())

tr = pd.DataFrame(transitions, columns=["from_status","to_status"]).value_counts().rename("transitions").reset_index()
print(tr.to_string())

fact = fact.merge(cust[["customer_id","full_name","segment"]], on="customer_id").merge(prods[["product_name","category"]], left_on="product_id", right_index=True)
out = dict(
  counters=dict(revenue=float(rev), orders=int(fact.order_id.nunique()), aov=float(q2(rev/fact.order_id.nunique())), margin_pct=round(float(100*mar/rev),1),
                units=int(fact.quantity.sum()), margin=float(mar)),
  daily=fact.groupby(["order_date","channel"]).revenue.sum().apply(float).reset_index().values.tolist(),
  channel=fact.groupby("channel").revenue.sum().apply(float).to_dict(),
  category=fact.groupby("category")[["revenue","margin"]].sum().map(float).reset_index().values.tolist(),
  top10=fact.groupby(["full_name","segment"]).agg(orders=("order_id","nunique"), revenue=("revenue","sum")).reset_index().assign(revenue=lambda d: d.revenue.apply(float)).sort_values("revenue", ascending=False).head(10).values.tolist(),
  kpi=kpi.to_dict("records"), transitions=tr.to_dict("records"),
  delivery=dict(on_time_pct=round(100*dl.ontime.sum()/len(dl),1), delivered=int(len(dl)), avg_transit=round(float(dl.transit.mean()),2)))
json.dump(out, open(sys.argv[2],"w"), default=lambda o: int(o) if hasattr(o,"item") else str(o), indent=1)
