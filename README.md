# Cloud Stack Cooperative Monitor

یک برنامه سبک CLI که هر ۴ سرویس ابری را در یک چرخه واحد و بسیار کم‌مصرف (پیش‌فرض هر ۶۰ ثانیه) به هم متصل می‌کند:

1. **Upstash Redis**: تولید شماره رویداد (`INCR cloudstack:event_seq`) و ثبت وضعیت `queued`
2. **CloudAMQP (RabbitMQ)**: ارسال رویداد به صف `cloudstack.events` و دریافت/تأیید فوری (`basic_get` + `basic_ack`)
3. **Neon Postgres**: ثبت/آپدیت وضعیت نهایی در جدول تک‌ردیفه `cloudstack_pipeline_state`
4. **Aiven Postgres**: آینه‌سازی و ثبت ممیزی در جدول تک‌ردیفه `cloudstack_audit_state`
5. **Upstash Redis**: ثبت نهایی `status=synced` و خلاصه در `cloudstack:summary` (همراه با TTL)

## اجرا

```powershell
# اجرای عادی (هر ۶۰ ثانیه یک چرخه بسیار سبک)
.\.venv\Scripts\python.exe .\main.py

# اجرای تکی برای تست سریع
.\.venv\Scripts\python.exe .\main.py --once

# تغییر فاصله زمانی (حداقل ۵ ثانیه)
.\.venv\Scripts\python.exe .\main.py --interval 30

# شبیه‌سازی آفلاین برای تست خروجی CLI
.\.venv\Scripts\python.exe .\main.py --dry-run --ticks 2 --interval 5
```

## بررسی در `redis-cli`

```bash
redis-cli --tls -u "$REDIS_URL" GET cloudstack:event_seq
redis-cli --tls -u "$REDIS_URL" GET cloudstack:status
redis-cli --tls -u "$REDIS_URL" HGETALL cloudstack:summary
```
