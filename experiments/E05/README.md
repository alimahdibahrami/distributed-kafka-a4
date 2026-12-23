# E05 — Invalid event

پیش‌نیاز استقرار و smoke موفق روی namespace مستقل A4 است. هر اجرا یک run_id تازه دارد و گروه پیش‌فرض از پیشوند a4 استفاده می‌کند.

```bash
experiments/E05/run.sh runs/E05-review
experiments/E05/verify.sh runs/E05-review
experiments/E05/cleanup.sh runs/E05-review
```

انتظار: رویداد معتبر قبل و بعد، رکورد نامعتبر با payload قابل خواندن، بازیابی با نسخه اصلاح‌شده و header ردیابی.

ورودی‌ها در `fixtures/scenario.json` به همراه `source/a4/model.py` ساخته می‌شوند. شاهد اصلی `observations.json`، فرمان‌ها و خروجی خام در `commands.jsonl` و نتیجهٔ ماشین‌خوان در `result.json` است. ابزار verify همهٔ checks را از شواهد محاسبه می‌کند. گروه Analytics در پایان به تنظیم اولیه بازمی‌گردد. cleanup داده‌های قابل بررسی را نگه می‌دارد.
