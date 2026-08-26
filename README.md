# Airflow + dag-factory + PythonVirtualenvOperator — PoC

PoC de um modelo onde as DAGs no Airflow **não contêm código de aplicação**.
Cada DAG apenas declara *qual pacote instalar* (via `pip`, de um índice privado
tipo JFrog Artifactory), *em qual versão de Python* rodar, e *qual função
chamar* — tudo isso via YAML (`dag-factory`) + um operator customizado em cima
do `PythonVirtualenvOperator`.

Roda 100% local, sem Docker/Kubernetes.

## O que isso demonstra

- **`PythonVirtualenvOperator`** cria uma venv isolada e efêmera por task,
  instala dependências (`requirements`) e destrói a venv ao final.
- **`python_version`** permite rodar cada DAG numa versão diferente de Python
  (aqui: 3.9, 3.10, 3.12), desde que o binário `pythonX.Y` exista no `PATH`.
- **`index_urls`** aponta a instalação para um índice PyPI privado (em prod:
  JFrog Artifactory; aqui: um `pypiserver` local simulando o papel do JFrog).
- Um **operator customizado** (`PackagePythonVirtualenvOperator`) elimina a
  necessidade de um arquivo `callables.py` por DAG — cada projeto só declara
  `entrypoint: "pacote:funcao"`.
- **`dag-factory`** gera as DAGs a partir de YAML, escaneando `dags/`
  recursivamente.

## Estrutura

```
dags/
  dagfactory_loader.py       # escaneia dags/ e carrega todo *.yml/*.yaml como DAG
  common/
    operators.py             # PackagePythonVirtualenvOperator (compartilhado)
  product_a/config.yml       # DAG "Pedidos"     - Python 3.9,  pacote pedidos_app
  product_b/config.yml       # DAG "Pagamentos"  - Python 3.10, pacote pagamentos_app
  product_c/config.yml       # DAG "Estoque"     - Python 3.12, pacote estoque_app

local_packages/               # simula os repositórios de código dos "produtos"
                               # (fora do Airflow, publicados no índice privado)
  pedidos_app/
  pagamentos_app/
  estoque_app/
  index_root/                # onde o pypiserver serve os .whl (fake JFrog)
```

## Pré-requisitos

- macOS/Linux
- [`uv`](https://docs.astral.sh/uv/) (`brew install uv`) — instala as
  múltiplas versões de Python sem precisar compilar
- `gh`/git (só se for clonar/versionar)

## Setup do zero

```bash
# 1. Interpretadores Python que as DAGs vão usar
uv python install 3.9 3.10 3.11 3.12
# 3.11 roda o Airflow em si; 3.9/3.10/3.12 são usados pelas tasks

# 2. venv do Airflow
uv python find 3.11   # confirma o path
"$(uv python find 3.11)" -m venv .venv
./.venv/bin/pip install --upgrade pip

AIRFLOW_VERSION=2.10.4
PYTHON_VERSION=3.11
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
./.venv/bin/pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
./.venv/bin/pip install dag-factory==1.1.0 "virtualenv==21.7.5" build pypiserver

# 3. build dos 3 "produtos" fake + índice local (fake JFrog)
mkdir -p local_packages/index_root
for pkg in pedidos_app pagamentos_app estoque_app; do
  ./.venv/bin/python -m build --wheel --outdir local_packages/index_root local_packages/$pkg
done
nohup ./.venv/bin/pypi-server run -p 9191 local_packages/index_root \
  > local_packages/pypiserver.log 2>&1 &

# 4. ajustar os paths absolutos de python_callable_file no YAML pro seu ambiente
#    (dags/product_*/config.yml apontam para common/operators.py)

# 5. subir o Airflow
source .env.airflow
export PATH="$PWD/.venv/bin:$HOME/.local/bin:$PATH"
nohup airflow standalone > airflow_home/standalone.log 2>&1 &

# senha do admin gerada no log:
grep "Login with username" airflow_home/standalone.log
```

Acesse `http://localhost:8090`.

## Pegadinhas importantes descobertas nesse PoC

1. **`requirements` como path (`.txt`)** é resolvido pelo Jinja *relativo à
   pasta da DAG* (`dag.folder`) — path absoluto quebra com `TemplateNotFound`.
2. **`python_version`** exige um binário `pythonX.Y` literal no `PATH` — o
   Airflow não instala Python nenhum sozinho.
3. **`virtualenv` precisa ser `>= 21.7.5`** — versões mais antigas não
   reconhecem interpretadores instalados via `uv`/`python-build-standalone`
   (erro `failed to find interpreter for Builtin discover`).
4. **`dag-factory` exige `python_callable_name`/`python_callable_file`** para
   qualquer operator que herde de `PythonOperator` — não tem como pular isso,
   mesmo com um operator customizado. A solução foi apontar essas duas chaves
   sempre para a mesma função genérica em `common/operators.py`.
5. **O código do `python_callable` é extraído via `inspect.getsource`** (texto
   puro, reexecutado na venv isolada) — não é serializado por pickle. Por
   isso a função runner não pode depender de closures; os parâmetros
   (`module_name`, `func_name`) viajam via `op_kwargs`, que são pickle de
   verdade.
6. **Import do pacote da task tem que ser feito dentro da função**, nunca no
   topo do arquivo — o scheduler faz parse do arquivo da DAG no *seu próprio*
   ambiente, que nunca tem o pacote instalado.
7. **macOS: `AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER=True`** é
   necessário — sem isso, tasks ocasionalmente travam para sempre num
   `fork()` seguido de chamada `setproctitle`/XPC (LaunchServices), um
   problema conhecido de macOS (chamar APIs do CoreFoundation logo após
   `fork()` sem `exec()` corrompe o estado dos Mach ports).

## Cache de venv (evitar reinstalar a cada execução)

Por padrão, `PythonVirtualenvOperator` cria a venv num diretório temporário
(`tempfile.TemporaryDirectory`) e **apaga tudo ao final da task** — toda
execução reinstala as dependências do zero.

Setando `venv_cache_path`, a venv passa a ser persistente e reusada:

```yaml
venv_cache_path: /caminho/persistente/venv_cache
```

O Airflow calcula um hash MD5 de `requirements + index_urls + python_version +
pip_install_options + system_site_packages` e guarda a venv em
`venv_cache_path/venv-<hash>`. Consequências:

- **seguro compartilhar o mesmo `venv_cache_path` entre DAGs diferentes** -
  dependências diferentes geram hashes diferentes, nunca colidem; DAGs com
  dependências *idênticas* automaticamente reusam a mesma venv
- se qualquer input do hash mudar (ex: bump de versão), a pasta antiga é
  destruída e recriada sozinha - nunca fica pacote desatualizado
  silenciosamente
- lock via `fcntl.flock` evita duas tasks concorrentes construírem a mesma
  venv ao mesmo tempo
- troca-se **reprodutibilidade total** (venv nova e testada do zero a cada
  run) por **velocidade** - avalie caso a caso

As três DAGs deste PoC (`product_a/b/c`) usam essa opção, todas apontando
para `airflow_home/venv_cache`.

## Migrando para JFrog real

Troque, em cada `config.yml`:

```yaml
index_urls:
  - "http://localhost:9191/simple/"
```

por:

```yaml
index_urls:
  - "https://usuario:{{ var.value.jfrog_token }}@seuartifactory.jfrog.io/artifactory/api/pypi/pypi-remote/simple"
```

Se o repositório virtual do Artifactory já faz proxy do PyPI público (comum),
uma única URL costuma bastar.
