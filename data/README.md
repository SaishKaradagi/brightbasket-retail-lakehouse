# Data

The source files are not stored in this repository. They are synthetic files from a training data pack and sit in the ADLS Gen2 `landing` container:

```
landing/
├── customers/      CRM snapshot (CSV)
├── products/       product catalog files (CSV)
├── carriers/       carrier reference data (CSV)
├── orders/         order events from web, app and marketplace (JSON)
└── shipments_cdc/  carrier CDC events: INSERT, UPDATE, DELETE (JSON)
```

Day 2 and day 3 arrive as new drops that are moved into `landing/` by a small arrival simulator, so the incremental logic can be tested on real new files.
