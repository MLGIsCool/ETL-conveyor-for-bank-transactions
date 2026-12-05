# add_bad_rows.py
import pandas as pd

path = "data/raw/bank_transactions.csv"

# Читаем существующий файл
df = pd.read_csv(path, encoding="utf-8-sig")

# Добавляем 3 заведомо «битые» строки
bad_rows = pd.DataFrame([
    {"TransactionID": "TX999999", "AccountID": "AC99999", "TransactionAmount": -50.00,
     "TransactionDate": "1/1/2024 12:00", "TransactionType": "Debit", "Location": "Moscow",
     "DeviceID": "D999", "IP Address": "1.1.1.1", "MerchantID": "M99", "Channel": "ATM",
     "CustomerAge": 25, "CustomerOccupation": "Engineer", "TransactionDuration": 10,
     "LoginAttempts": 1, "AccountBalance": 1000.0},

    {"TransactionID": "TX999998", "AccountID": "", "TransactionAmount": 100.00,
     "TransactionDate": "1/1/2024 12:00", "TransactionType": "Debit", "Location": "Moscow",
     "DeviceID": "D999", "IP Address": "2.2.2.2", "MerchantID": "M99", "Channel": "Online",
     "CustomerAge": 30, "CustomerOccupation": "Doctor", "TransactionDuration": 15,
     "LoginAttempts": 1, "AccountBalance": 2000.0},

    {"TransactionID": "TX999997", "AccountID": "AC99997", "TransactionAmount": 150.00,
     "TransactionDate": "not_a_date", "TransactionType": "Debit", "Location": "Moscow",
     "DeviceID": "D999", "IP Address": "3.3.3.3", "MerchantID": "M99", "Channel": "Branch",
     "CustomerAge": 35, "CustomerOccupation": "Retired", "TransactionDuration": 20,
     "LoginAttempts": 1, "AccountBalance": 3000.0},
])

# Сохраняем обратно в тот же файл (без индекса, в UTF-8)
pd.concat([df, bad_rows], ignore_index=True).to_csv(path, index=False, encoding="utf-8")
print(f"Добавлено {len(bad_rows)} битых строк. Всего строк: {len(df) + len(bad_rows)}")