# Usa un'immagine leggera ufficiale di Python 3.11
FROM python:3.11-slim

# Imposta la cartella di lavoro dentro il container
WORKDIR /app

# Copia l'elenco delle librerie e le installa
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copia il codice Python dentro il container
COPY main.py .

# Avvia il server FastAPI sulla porta 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]