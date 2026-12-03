# Imagen liviana de Python (la que sugiere el enunciado)
FROM python:3.12-slim-bullseye

# El código vive en /app
WORKDIR /app

# Dependencias primero: si solo cambia app.py, Docker reutiliza esta capa
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py ./

# Puerto en el que escucha el contenedor (hay que ponerlo igual en ECS)
EXPOSE 8000

# Servidor ASGI uvicorn sirviendo el objeto "app" de app.py
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
