# \# Trading Platform — Homework 1

# 

# Piattaforma di trading simulato basata su architettura a microservizi (FastAPI, gRPC, PostgreSQL, Docker Compose) con pattern \*database-per-service\* e acquisizione dei prezzi giornalieri tramite Twelve Data API.

# 

# \## Servizi e porte

# 

# | Servizio | Porta Host | Swagger UI | Responsabilità |

# | :--- | :--- | :--- | :--- |

# | `users-service` | `8001` | http://localhost:8001/docs | Anagrafica utenti e chiusura coordinata dell'account |

# | `market-data-service` | `8002` | http://localhost:8002/docs | Watchlist, prezzi OHLCV e sync giornaliero (22:15 `Europe/Rome`) |

# | `portfolio-service` | `8003` | http://localhost:8003/docs | Portafogli, saldo cash, posizioni e server gRPC interno (`:50051`) |

# | `orders-service` | `8004` | http://localhost:8004/docs | Ordini `BUY`/`SELL` con `Idempotency-Key` e retry gRPC |

# 

# > I 4 database PostgreSQL (`users\_db`, `market\_data\_db`, `portfolio\_db`, `orders\_db`) sono isolati su reti Docker private dedicate e non espongono porte sull'host.

# 

# \## Prerequisiti

# 

# \* Docker e Docker Compose

# \* Una chiave API di \[Twelve Data](https://twelvedata.com/)

# 

# \## Configurazione e avvio

# 

# 1\. Creare il file `.env` nella root del progetto inserendo la propria chiave API:

# &#x20;  ```env

# &#x20;  TWELVE\_DATA\_API\_KEY=inserisci\_qui\_la\_api\_key

# 

# 

# \## Struttura del repository

# 

# 

# .

# ├── compose.yaml                  # Orchestrazione dei 4 microservizi, 4 DB, reti private e volumi

# ├── .env.example                  # Template variabili d'ambiente (TWELVE\_DATA\_API\_KEY)

# ├── .gitignore                    # Esclusione di .env, cache Python e file temporanei

# ├── README.md                     # Istruzioni di configurazione, avvio e test

# ├── proto/                        # Definizione interfaccia gRPC (portfolio.proto)

# ├── users-service/                # Microservizio anagrafica utenti e DELETE coordinata

# │   ├── Dockerfile

# │   ├── requirements.txt

# │   └── app/                      # Endpoint FastAPI, modelli SQLAlchemy, client HTTP

# ├── market-data-service/          # Microservizio watchlist, prezzi OHLCV e scheduler 22:15

# │   ├── Dockerfile

# │   ├── requirements.txt

# │   └── app/                      # Endpoint FastAPI, modelli DB, integrazione Twelve Data

# ├── portfolio-service/            # Microservizio portafogli (API REST + server gRPC :50051)

# │   ├── Dockerfile

# │   ├── requirements.txt

# │   └── app/                      # Endpoint REST, server gRPC ApplyOrder, lock FOR UPDATE

# └── orders-service/               # Microservizio ordini (API REST + client gRPC con retry)

# &#x20;   ├── Dockerfile

# &#x20;   ├── requirements.txt

# &#x20;   └── app/                      # Endpoint FastAPI, gestione stato PENDING e Idempotency-Key

# ```

