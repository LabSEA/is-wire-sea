# Publicação no PyPI

O pacote Python deste projeto se chama `is-wire-sea` e é publicado automaticamente no PyPI pelo GitHub Actions.

## Como funciona

O workflow está em `.github/workflows/main.yml`. O envio de uma tag no formato `v*.*.*` executa os testes, gera as distribuições e as publica no PyPI.

Antes de publicar, o workflow verifica se a tag corresponde à versão em `pyproject.toml`. Não é necessário criar um GitHub Release manualmente.

## Publicar uma nova versão

Atualize `version` em `pyproject.toml` e o registro do pacote local em `uv.lock`.
Por exemplo, a release 3.0.0 inclui a mudança incompatível de `unsubscribe()`
em filas nomeadas. Revise `CHANGELOG.md`, `MIGRATION.md` e os arquivos que serão
incluídos, execute os testes e envie a branch principal:

```bash
git add pyproject.toml uv.lock MANIFEST.in CHANGELOG.md README.md MIGRATION.md COMPATIBILITY.md \
  AGENTS.md src tests scripts .github/workflows/main.yml
git commit -m "release: v3.0.0"
git push origin main
```

Em seguida, crie uma tag com a mesma versão:

```bash
git tag v3.0.0
git push origin v3.0.0
```

O GitHub Actions publicará automaticamente a distribuição `is-wire-sea==3.0.0` no PyPI.

Gere os pacotes em um diretório vazio para não misturar artefatos de versões
anteriores. Valide o wheel e o sdist antes de enviar a tag:

```bash
python -m build --outdir dist/3.0.0
twine check --strict dist/3.0.0/*
```

## Trusted Publisher

O projeto no PyPI deve ter um Trusted Publisher configurado com:

```text
Owner: LabSEA
Repository name: is-wire-sea
Workflow name: main.yml
Environment name: pypi
```

No GitHub, crie ou configure o ambiente `pypi` em `Settings > Environments`. O workflow usa OIDC, portanto não armazena token permanente do PyPI como secret.

## Atenção

O PyPI não permite substituir arquivos de uma versão já publicada. Para corrigir uma publicação, aumente a versão. A opção `skip-existing: true` evita que uma reexecução falhe quando os mesmos arquivos já estiverem disponíveis; ela não substitui arquivos existentes.
