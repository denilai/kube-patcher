# --- Этап 1: Сборка зависимостей ---
FROM python:3.9-slim AS builder

WORKDIR /install

# Копируем только файл зависимостей для кэширования слоев
COPY requirements.txt .

# Устанавливаем зависимости в отдельную директорию
RUN pip install --no-cache-dir --prefix="/install" -r requirements.txt

# --- Этап 2: Финальный образ ---
FROM python:3.9-slim

WORKDIR /app

# Копируем установленные зависимости из сборщика
COPY --from=builder /install /usr/local

# Копируем исходный код
COPY patcher.py .
COPY .helm/config.yaml .

# Запускаем скрипт
CMD ["python", "patcher.py"]