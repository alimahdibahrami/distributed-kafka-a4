# E02 — Consumer Pod failure

پیش‌نیاز استقرار و smoke موفق روی namespace مستقل A4 است. هر اجرا یک run_id تازه دارد و گروه پیش‌فرض از پیشوند a4 استفاده می‌کند.

```bash
experiments/E02/run.sh runs/E02-review
experiments/E02/verify.sh runs/E02-review
experiments/E02/cleanup.sh runs/E02-review
```

انتظار: حذف Pod دارای assignment وسط backlog، تغییر اعضا، پیشروی پارتیشن قبلی توسط عضو دیگر و تطبیق ACK و DB.

ورودی‌ها در `fixtures/scenario.json` به همراه `source/a4/model.py` ساخته می‌شوند. شاهد اصلی `observations.json`، فرمان‌ها و خروجی خام در `commands.jsonl` و نتیجهٔ ماشین‌خوان در `result.json` است. ابزار verify همهٔ checks را از شواهد محاسبه می‌کند. گروه Analytics در پایان به تنظیم اولیه بازمی‌گردد. cleanup داده‌های قابل بررسی را نگه می‌دارد.
