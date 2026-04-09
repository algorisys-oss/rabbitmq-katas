# rabbitmq-katas frontend

SolidJS + Vite + Tailwind CSS exercise runner UI.

## Setup

```bash
npm install
npm run dev
```

The dev server runs on http://localhost:3000 by default.

## Backend proxy

API requests to `/api` are proxied to the backend. Set `VITE_API_BASE_URL` to override the default backend URL:

```bash
VITE_API_BASE_URL=http://localhost:4000 npm run dev
```
