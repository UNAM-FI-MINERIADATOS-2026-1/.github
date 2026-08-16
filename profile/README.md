# Minería de Datos a Escala

**Facultad de Ingeniería, UNAM** · Data Mesh, Lakehouse e IA · 10 capítulos · 16 semanas

Esta organización (`UNAM-FI-MINERIADATOS-2026-1`) es el aula del curso. Aquí vive el template, los repos privados de cada alumna/o y la mecánica de entrega. Este README es la guía de **cómo funciona el curso de punta a punta**. El alumno que acepte Classroom debería poder leer solo esto y saber qué hacer el día 1, el día de una entrega y el día del oral.

| Qué | Dónde |
|-----|--------|
| Ebook (notas, no hay LaTeX) | https://eda2-ebook-509314519015.us-central1.run.app/mesh/ |
| Template / repo del curso | [`mineria-datos`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos) |
| Classroom | [UNAM-FI-MINERIADATOS-2027-1](https://classroom.github.com/classrooms/258701478-unam-fi-mineriadatos-2027-1) |
| Temario canónico | [`docs/TEMARIO.md`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/blob/master/docs/TEMARIO.md) |
| Fichas de dominio | [`docs/DOMINIOS.md`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/blob/master/docs/DOMINIOS.md) |
| Tu repo (después de aceptar) | `mineria-datos-<tu-github>` **en esta org**, privado |

Staff: [@NoSoyRo](https://github.com/NoSoyRo) (profesor) · [@Ameyalli-CarlosSierra](https://github.com/Ameyalli-CarlosSierra) · [@edreo-e](https://github.com/edreo-e).

---

## 1. Qué es este curso (y qué no)

No es un curso de “entrené un modelo en un CSV de Kaggle”.
No es un curso de Spark por Spark.
No es un curso de gobernanza en PowerPoint.

Es un curso de **minería de datos a escala**. La tesis, palabra por palabra:

> **Medallion es la arquitectura *interna* de un producto de datos. Data Mesh es cómo se organizan *muchos* productos de datos entre dominios.** PySpark es el motor que los mueve, la minería es lo que se construye encima, y la IA moderna es a la vez consumidora del mesh y herramienta para gobernarlo.

Tres confusiones que el curso corta desde la semana 1:

1. **Minería ≠ ingeniería ≠ análisis.** La minería descubre regularidades y modelos. La ingeniería hace que el dato exista, sea correcto y se pueda volver a producir. El análisis responde una pregunta de negocio con lo que ya está servido. Las tres se tocan; ninguna sustituye a las otras.
2. **Lakehouse ≠ Data Mesh.** El lakehouse (bronze / silver / gold, Delta/Iceberg, ACID) resuelve el problema *técnico* de un producto. El mesh resuelve el problema *organizacional* de muchos dueños que se estorban. Un lakehouse centralizado con veinte equipos esperando al equipo de datos **no** es un mesh.
3. **Un modelo no es un pipeline.** `fit()` sin linaje, sin grano, sin repro y sin dueño es un notebook, no minería a escala.

### Caso transversal: Metrópoli

Metrópoli es un data mesh de **datos urbanos de la Ciudad de México**. Ocho dominios, cada uno con dueño institucional distinto, naturaleza de dato distinta y dolor propio. El hilo narrativo es el **lazo del acuífero**: extracción → hundimiento → fractura → fuga. El producto que cierra el semestre —el que hoy nadie tiene— es un **índice de vulnerabilidad** que cruza dominios.

| Cap | Dominio | Qué enseña al entrar |
|-----|---------|----------------------|
| 1 | *panorama* | El mapa y por qué un lago central no escala |
| 2 | `energia` | Volumen, columnar, partición, skew |
| 3 | `clima` | Joins, Catalyst, ventanas |
| 4 | `catastro` | Tabla, ACID, MERGE, time travel, SCD2 |
| 5 | `agua` | Ingesta, bronze/silver, watermarks, gates |
| 6 | `territorio` | Grano, estrella, gold, servicio |
| 7 | *ensamblaje* | Contratos, productos, SLOs (ya hay 5 dominios estorbándose) |
| 8 | `reportes` | Plataforma, catálogo, linaje, PII |
| 9 | `aire`, `geotecnia` | Features, leakage, métrica honesta, equidad |
| 10 | *todo el mesh* | RAG, agentes, copiloto, costo/riesgo |

**Principio de construcción: mesh incremental.** Cada capítulo incorpora un dominio y **no descarta ninguno anterior**. Si un dominio se introduce y nunca se vuelve a usar, sobra.

### Prerrequisitos

- Python intermedio (funciones, clases, venv)
- SQL (joins, agregaciones, ventanas)
- Estadística descriptiva e inferencial básica
- Git y terminal
- **No** se pide Spark ni nube previa

---

## 2. Mapa de la organización (qué repo es cuál)

```
UNAM-FI-MINERIADATOS-2026-1          ← esta org (staff + alumnos)
├── mineria-datos                   ← TEMPLATE. Ebook + labs + agentes
├── mineria-datos-<github>          ← un repo privado por alumno (Classroom)
├── UNAM-FI-MINERIADATOS-2027-1     ← puerta del classroom / este texto
└── .github                         ← perfil de la org (este README)
```

- El alumno **nunca** hace fork del template ni abre PR contra `mineria-datos`.
- El alumno trabaja en **su** repo, en una **rama**, y abre PR hacia **su** `main`.
- El profesor no califica un zip ni un Classroom “submit”. Califica el **review requested** al staff.

GitHub Classroom (nombre 2027-1, org 2026-1) se usa para *nacer* el repo privado. A partir de ahí, todo es GitHub normal: ramas, PRs, Actions, reviews.

**Un assignment por curso, no por práctica.** Doce assignments = doce repos por persona = caos. Un link el día 1.

---

## 0. Paso 0 — antes de la primera clase

Esto es **preparación**, no la práctica 1. Si lo saltas, la primera hora se te va en pip y en clonar el repo equivocado. No implementes el lab; llega pudiendo hablar.

### Checklist (hazlo en este orden)

1. **Google Classroom — lo primero.** [classroom.google.com](https://classroom.google.com) → Unirse a clase → código **`4gsp6ovk`**. Ahí están avisos, calendario y la lista oficial del grupo. Sin esto el profe no puede sincronizar el roster con GitHub.
2. **Cuenta de GitHub del semestre.** Una sola. El roster liga Google Classroom ↔ `@login`. Si cambias de usuario a mitad, pierdes el repo.
3. **GitHub Classroom — después**, cuando el profe sincronice y mande **un** link. Autoriza GitHub Classroom. Nace `UNAM-FI-MINERIADATOS-2026-1/mineria-datos-<tu-login>`, privado. Si no te nació el repo, no seguiste: escribe al ayudante **antes** de clase, no en el salón.
4. **Clona el tuyo**, no el template del profe:

```bash
git clone git@github.com:UNAM-FI-MINERIADATOS-2026-1/mineria-datos-TUUSER.git
cd mineria-datos-TUUSER
```

Si no tienes SSH, configura una llave o usa HTTPS. `git push` tiene que funcionar **hoy**, no el día de la primera entrega.

5. **Python 3.11+, Git, editor.** Crea un venv y comprueba que la máquina vive:

```bash
python3 -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
make test
```

Verde = listo. Rojo = problema de setup (lo arreglas ahora). No instales Docker/Spark/MinIO todavía: eso es para labs posteriores. El temario pide **16 GB de RAM** a partir del volumen de `energia`; si tu laptop no llega, avísale al ayudante **antes** de la semana 3.

6. **Lee cómo se entrega** (este README §4 y el [README del template](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos) §1). La regla de oro: trabajas en una **rama** de **tu** repo → PR a **tu** `main` → **Reviewers → @NoSoyRo**. Un PR en draft solo corre pytest. Pedir review a un compañero no entrega.
7. **Lee el [capítulo 1 del ebook](https://eda2-ebook-509314519015.us-central1.run.app/mesh/capitulo/fundamentos)** (Del dato al valor). Prioridad: Metrópoli, los 8 dominios, y la historia warehouse → lake → lakehouse → mesh. No hace falta Catalyst ni Delta el día 1.
8. **Abre** [`practicas/01-fundamentos/`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/tree/master/practicas/01-fundamentos) y el `defensa.md` vacío. Eso lo llenas **después** de la primera clase, con lo que se rompió en el pizarrón.

### Listo para el salón si…

- `make test` te corrió en **tu** clone.
- Sabes que no vas a hacer fork del template.
- En 30 segundos, con tus palabras: **minería ≠ ingeniería ≠ análisis**, y **por qué un lago central deja de escalar** (el cuello es organizacional antes que técnico).

Si no puedes decir eso, reléete el cap. 1. Si `make test` no corre, no es minería: es setup.

---

## 3. Día 1 del alumno (inscripción)

1. Ya estás en Google Classroom (`4gsp6ovk`). Si no, únete **antes** de pedir el repo.
2. Entra al link de GitHub Classroom que manda el profesor (un assignment). Autoriza y acepta. Nace `UNAM-FI-MINERIADATOS-2026-1/mineria-datos-<tu-login>`.
3. Clona **ese** repo, no el template:

```bash
git clone git@github.com:UNAM-FI-MINERIADATOS-2026-1/mineria-datos-TUUSER.git
cd mineria-datos-TUUSER
```

4. Lee el [README del template](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos) §1 y abre el ebook.
5. Arranque mínimo para comprobar que tu máquina vive:

```bash
pip install -e ".[dev]"
make test
```

Si Classroom ya no existe (GitHub lo retira el **28 de agosto de 2026**), el profesor te da acceso a un repo creado a mano con el mismo template. La entrega no cambia: rama → PR a tu `main` → pedir review.

---

## 4. Cómo se trabaja una unidad (el loop de cada capítulo)

En clase se proyecta el ebook. Se rompe un invariante en el pizarrón (un gate, un grano, un contrato, un leakage). Tú implementas.

```
leer el capítulo
    → abrir rama practica-0X-…
        → código + defensa.md con TUS números
            → pytest / make test en local
                → PR a main (draft está bien; solo corre CI)
                    → cuando esté listo: Reviewers → @NoSoyRo
                        → 3 agentes comentan en el PR
                            → el humano pone la nota
                                → oral relámpago en salón
```

Carpetas en tu repo:

```
practicas/0X-tema/     el lab del capítulo
tareas/0X-tema/        teoría + experimento + código (estilo 4)
examenes/0X-tema/      take-home más duro
proyecto/              índice de vulnerabilidad (cierre)
```

Cada carpeta trae `README.md` (qué hacer) y `defensa.md` (qué números tienes que anotar). Un `defensa.md` vacío o de Wikipedia es techo 6.

### Comandos típicos

```bash
git checkout -b practica-05-bronze-silver
# …trabajas, corres tests, llenas defensa.md…
git add practicas/05-bronze-silver/
git commit -m "practica bronze-silver"
git push -u origin practica-05-bronze-silver
```

En GitHub: **Compare & pull request** → base `main` de **tu** repo.

- El PR puede ser **draft**. Ahí solo corre pytest/CI. Eso **no** es entregar.
- Cuando el lab está listo: **Reviewers** → `@NoSoyRo` (o un ayudante de la tabla).
- Ese clic es la entrega. El timestamp del *review requested* es la fecha oficial.
- Si empujas más commits después, **no cuenta** como re-entrega. Quita al reviewer y vuélvelo a pedir.

Pedir review a un compañero no entrega. No dispara agentes. No deja timestamp.

### Re-entrega

1. Quita al reviewer (Reviewers → X).
2. Empuja los cambios.
3. Vuelve a pedir review al staff.
4. Los agentes vuelven a correr y **actualizan** su comentario en el mismo PR.

### Tardías

| Retraso (desde el deadline de la unidad) | Penalización |
|------------------------------------------|--------------|
| 1–2 días | −10% |
| 3–5 días | −25% |
| más de 5 días | −50% |

Cuenta el *review requested*, no el primer commit ni el “lo tenía en local”.

---

## 5. Qué corre la máquina y qué mira un humano

### Al abrir el PR (siempre)

CI / pytest del repo. Verde no es 10. Verde es “no está roto de forma tonta”.

### Al pedir review al staff (solo entonces)

Tres agentes (Grok) leen el diff y comentan en el PR. **Estiman. No califican.**

| Agente | Archivo en el template | Mira | Peso del eje |
|--------|------------------------|------|--------------|
| Correctitud | `AGENTE_correctitud.md` | ¿Corre? ¿Repro? ¿Leakage mecánico? ¿Gates? | 40% |
| Defensa | `AGENTE_defensa.md` | ¿`defensa.md` tiene **tus** hashes/métricas? | 35% |
| Código | `AGENTE_codigo.md` | ¿Se lee el pipeline o pegaron Kaggle? | 25% |

Outcomes por capítulo: [`RUBRICA_UNIDADES.md`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/blob/master/RUBRICA_UNIDADES.md).

El profesor (o ayudante) pone la nota. Un oral de 30 segundos puede bajar el techo aunque los agentes hayan sido generosos.

### Preguntas de oral (ejemplos)

- ¿Qué hace silver que bronze no?
- ¿Cuál es el grano de esa tabla gold y quién se pelea si lo cambias?
- ¿Dónde se te filtró el futuro?
- ¿Quién es el dueño institucional de `energia` y qué rompes si cambias una columna sin versión?
- ¿Qué hash cambió al reejecutar y por qué?
- ¿Qué **no** puedes afirmar con tu índice de vulnerabilidad?

Si no puedes responder en 30 s, techo 6.

---

## 6. Política de IA

Todo el mundo usa un LLM. Eso no es trampa.

**Permitido**

- Esqueleto de pipeline, contratos, tests.
- “¿Por qué falló este quality gate / este join sesgado?”
- “Crítica mi `defensa.md`: ¿dónde estoy de vago?”

**Prohibido (y se nota)**

- Inventar métricas (F1 0.99 sin el JSON que salió de **tu** máquina).
- Leakage: usar la etiqueta o información del futuro como feature.
- Esconder un cambio de `seed` para que “salga bonito”.
- Copiar el repo, el notebook o la defensa del compañero. Cada repo es privado; el staff ve los dos.

La defensa pide explícitamente que pegues 5–10 líneas que el modelo te dio **mal** y qué test/gate rompían. Si no tienes ese párrafo, no usaste la IA como herramienta: la usaste como autor.

---

## 7. Evaluación oficial

Viene del temario, no de un SaaS de churn.

| Componente | Peso | Qué es |
|------------|------|--------|
| Laboratorios por capítulo (10) | 40% | `practicas/0X-…` (+ tareas/exámenes de la unidad) |
| Calidad de código, tests y CI | 15% | Repro, gates, PRs verdes, se lee el pipeline |
| Proyecto final | 30% | Mesh + [índice de vulnerabilidad](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/tree/master/proyecto) |
| Presentación y defensa técnica | 15% | Oral de cierre (10 min) + orales relámpago |

Por entrega individual: tests/repro 40 · defensa 35 · código 25.

**Techos (binarios, no se negocián con pytest verde)**

| Situación | Techo |
|-----------|-------|
| Tests / CI rojos | ≤ 5 |
| Leakage evidente o métrica hardcodeada | ≤ 4 |
| `defensa.md` vacía o genérica | ≤ 6 |
| Oral fallido | ≤ 6 |

**Para aprobar:** calificación final ≥ 6, al menos 60% de los labs con entrega válida, proyecto entregado **y** defendido.

Tarea estilo 4: teoría 30 · experimento con tus números 35 · código 35.
Examen take-home: más duro que el lab. Si piden un argumento y pegas Wikipedia, esa parte vale 0.

---

## 8. Los 10 capítulos (qué se espera de ti)

Ebook: cada título es un link.

### Parte I — Fundamentos

**[1. Del dato al valor](https://eda2-ebook-509314519015.us-central1.run.app/mesh/capitulo/fundamentos)** · panorama · semana 1  
Mapa de Metrópoli, KDD, warehouse → lake → lakehouse → mesh. Distingue las tres disciplinas.  
Lab: [`practicas/01-fundamentos`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/tree/master/practicas/01-fundamentos).

### Parte II — El motor

**[2. Datos distribuidos y formatos](https://eda2-ebook-509314519015.us-central1.run.app/mesh/capitulo/distribuido)** · `energia` · semanas 2–3  
Partición, shuffle, Parquet, compresión, skew (Iztapalapa no es anécdota: es la causa del sesgo).  
Lab: [`practicas/02-distribuido`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/tree/master/practicas/02-distribuido).

**[3. PySpark en profundidad](https://eda2-ebook-509314519015.us-central1.run.app/mesh/capitulo/spark)** · `clima` · semanas 3–5  
Driver/ejecutores, Catalyst, joins, AQE, ventanas. Lees el plan físico; no adivinas.  
Lab: [`practicas/03-spark`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/tree/master/practicas/03-spark).

### Parte III — Medallion

**[4. Lakehouse](https://eda2-ebook-509314519015.us-central1.run.app/mesh/capitulo/lakehouse)** · `catastro` · semana 6  
Del directorio de Parquet a la tabla. ACID, MERGE idempotente, time travel, SCD2.  
Lab: [`practicas/04-lakehouse`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/tree/master/practicas/04-lakehouse).

**[5. Bronze y Silver](https://eda2-ebook-509314519015.us-central1.run.app/mesh/capitulo/ingesta)** · `agua` · semanas 7–8  
Bronze = lo que llegó, como llegó. Silver = gates, watermarks, dedup, historización.  
Lab: [`practicas/05-bronze-silver`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/tree/master/practicas/05-bronze-silver).

**[6. Gold y servicio](https://eda2-ebook-509314519015.us-central1.run.app/mesh/capitulo/gold)** · `territorio` · semana 9  
Grano explícito. Un KPI, muchos consumidores, una sola lógica.  
Lab: [`practicas/06-gold`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/tree/master/practicas/06-gold).

### Parte IV — El mesh

**[7. Data Mesh](https://eda2-ebook-509314519015.us-central1.run.app/mesh/capitulo/mesh)** · ensamblaje · semanas 10–11  
Cuatro principios, data product, contrato, SLO. Ya hay cinco dominios operando.  
Lab: [`practicas/07-mesh`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/tree/master/practicas/07-mesh).

**[8. Plataforma y gobernanza federada](https://eda2-ebook-509314519015.us-central1.run.app/mesh/capitulo/plataforma)** · `reportes` · semana 12  
Self-serve, catálogo, linaje, políticas como código, PII.  
Lab: [`practicas/08-plataforma`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/tree/master/practicas/08-plataforma).

### Parte V — Inteligencia

**[9. Minería y ML sobre el mesh](https://eda2-ebook-509314519015.us-central1.run.app/mesh/capitulo/ml)** · `aire`, `geotecnia` · semanas 13–14  
Features sin fuga temporal. Métrica atada al costo del error. Baseline. Equidad.  
Lab: [`practicas/09-ml`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/tree/master/practicas/09-ml).

**[10. IA de vanguardia](https://eda2-ebook-509314519015.us-central1.run.app/mesh/capitulo/ia)** · todo el mesh · semana 15  
Embeddings, RAG evaluado con métricas, agentes con supervisión, costo/latencia/riesgo.  
Lab: [`practicas/10-ia`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/tree/master/practicas/10-ia).

**Proyecto (semana 16):** [`proyecto/`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/tree/master/proyecto) — el índice tiene que cruzar **más de un** dominio. Un churn de SaaS no es el proyecto.

---

## 9. Calendario (16 semanas)

| Sem | Cap | En el salón | Pedir review de |
|-----|-----|-------------|-----------------|
| 1 | 1 | KDD, arquitecturas, mapa de Metrópoli | P1; abre T1 |
| 2–3 | 2 | Particiones, Parquet, skew | P2, T2 |
| 3–5 | 3 | Spark, joins, Catalyst | P3, T3; abre E3 |
| 6 | 4 | Delta/Iceberg, MERGE, time travel | P4, E4 |
| 7–8 | 5 | Bronze/Silver, gates, watermarks | P5, T5 |
| 9 | 6 | Gold, grano, servicio | P6, E6 |
| 10–11 | 7 | Contratos, productos, SLOs | P7, T7 |
| 12 | 8 | Catálogo, linaje, PII | P8, E8 |
| 13–14 | 9 | Features, leakage, métrica honesta | P9, T9, E9 |
| 15 | 10 | RAG / copiloto | P10; avanza proyecto |
| 16 | — | Presentaciones (10 min) | cierra `proyecto/` |

Las fechas exactas de cada deadline las anuncia el profesor en clase. Este calendario es el ritmo, no el syllabus legal de la Facultad.

---

## 10. Entorno técnico

### Lo que ya corre en el template

```bash
pip install -e ".[dev]"
make generate TEAM=configs/teams/team01.yaml RUN_DATE=2026-02-01
make pipeline TEAM=configs/teams/team01.yaml RUN_DATE=2026-02-01
make test
```

`src/md_lakehouse/` es un lakehouse ejecutable (bronze → silver → gold, repro por seed). Sirve para **practicar gates, hashes y CI** mientras los generadores de los 8 dominios de Metrópoli se van incorporando. **La nota y el temario siguen a los 10 capítulos del ebook**, no a un caso de churn/LTV.

Regla de oro: mismo `seed` + mismos parámetros = **mismos hashes**. Si no, no es reproducible y el agente de correctitud te parte.

### Lo que describe el ebook (labs grandes)

`docker compose` local, sin costo de nube:

```
postgres + debezium   fuente OLTP y CDC
minio                 object store (S3)
spark                 motor
delta lake            tabla transaccional
dagster               orquestación por assets
mlflow                modelos
openmetadata          catálogo
marquez               linaje (OpenLineage)
qdrant                vectores (capítulo 10)
```

Requisito de máquina del temario: **16 GB de RAM** y ~40 GB libres. Si tu laptop no llega, trabaja en la sala o pide máquina al ayudante **antes** de la semana 3.

Datos generados (`data/`) no se commitean. Están en `.gitignore`.

---

## 11. Para el profesor y los ayudantes

Detalle de salón: [`PROFESOR.md`](https://github.com/UNAM-FI-MINERIADATOS-2026-1/mineria-datos/blob/master/PROFESOR.md) (no lo compartas en clase). Roster y Classroom: workspace `clases/agentes/CLASSROOM.md`.

### Antes del día 1

1. Manda el código de **Google Classroom `4gsp6ovk`**. Eso es el paso 0 del alumno.
2. Cuando ya hay gente en Google: GitHub Classroom → Students / Settings → conectar Google Classroom / **Import roster**. El CLI no hace esto.
3. Marca `mineria-datos` como **template**.
4. Org → Settings → Secrets → Actions: `XAI_API_KEY`, acceso **all repositories** (o todos los privados). Sin esto los agentes no corren.
5. GitHub Classroom → **un** assignment individual → starter = ese template → un link.
6. No metas `PROFESOR.md` en un zip para alumnos; ya está en el repo, que lo ignoren.

### Cómo nace el roster

Cuando ya aceptaron:

```bash
gh extension install github/gh-classroom   # una vez
cd /Users/rod/clases
./agentes/exportar_roster.sh
```

Eso escribe login de GitHub, identifier del roster y URL del repo. El CSV oficial nombre↔GitHub se baja en Classroom → Students. Sin ese CSV no hay liga cuenta UNAM ↔ `@github`.

```bash
gh classroom list
gh classroom assignments -c 327263
gh classroom accepted-assignments -c 327263
```

Los miembros de la org hoy (staff) **no** son el roster. Los alumnos aparecen cuando aceptan el assignment.

### Plan B — Classroom se apaga el 28 ago 2026

Si el semestre empieza después:

1. Template interno o público en esta org.
2. Por cada fila del CSV (nombre, cuenta, github):

```bash
gh repo create UNAM-FI-MINERIADATOS-2026-1/mineria-datos-$user \
  --template UNAM-FI-MINERIADATOS-2026-1/mineria-datos --private
# gh api para darles push
```

3. Misma entrega: PR a `main` + review a `@NoSoyRo`.
4. Los agentes no cambian. El secret `XAI_API_KEY` sigue siendo el que importa.

### Cómo dar la clase

Proyecta el ebook. Un dominio nuevo o un invariante por sesión. Rompe un gate / un grano / un contrato en el pizarrón. Manda el lab. No conviertas la clase en un tour del SaaS de `make generate` si ese día el capítulo es mesh o RAG.

---

## 12. Staff y a quién pedir review

| GitHub | Rol | ¿Dispara agentes? |
|--------|-----|-------------------|
| [@NoSoyRo](https://github.com/NoSoyRo) | Profesor | Sí |
| [@Ameyalli-CarlosSierra](https://github.com/Ameyalli-CarlosSierra) | Ayudante | Sí |
| [@edreo-e](https://github.com/edreo-e) | Ayudante | Sí |
| un compañero | — | **No** (y no es entrega) |

Dudas de enunciado: issue en **tu** repo o pregunta en clase. No abras issues en el template pidiendo que te implementen el lab.

---

## 13. Preguntas frecuentes

**¿Puedo entregar en el template?**  
No. El template no es tu repo. Classroom te da uno privado.

**¿Puedo hacer un solo PR para todo el semestre?**  
Técnicamente sí; pedagógicamente no. Una rama / un PR por unidad. El agente mira las carpetas tocadas. Mezclar P5 con P9 es confuso para ti y para quien califica.

**¿pytest verde es 10?**  
No. Es el piso para no tener techo 5. La nota vive en la defensa, el oral y que el pipeline se lea.

**¿Y si no me corre Spark?**  
Empieza con el lakehouse local (`make generate` / `make test`). Los labs de volumen (`energia`) y de mesh se avisan con tiempo. 16 GB no es capricho.

**¿Dónde está el libro en PDF?**  
No hay. El ebook es la fuente. El temario en markdown es el esqueleto.

**¿Puedo usar ChatGPT / Copilot / Grok?**  
Sí. Lee §6. Trae números tuyos y prepárate el oral.

**¿Qué pasa si copio al compañero?**  
Los dos repos son visibles para el staff. Techo de leakage/copia (≤4) y conversación en oral. No es un warning: es la nota.

---

## 14. Definición de “el curso está listo” (staff)

- [ ] Ebook en `/mesh/` accesible
- [ ] Template `mineria-datos` limpio (labs = 10 capítulos, sin LaTeX ni factory)
- [ ] Secret `XAI_API_KEY` en la org
- [ ] Un assignment de Classroom (o plan B post-28-ago)
- [ ] Alumnos aceptaron → roster exportado
- [ ] Semana 1: P1 con review de verdad, no un ensayo de “luego lo vemos”
