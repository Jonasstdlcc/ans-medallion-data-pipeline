# Pipeline de Dados ANS - Arquitetura Medalhão (PySpark)

Este projeto implementa um pipeline de dados utilizando a **Arquitetura Medalhão** para processar e analisar as Informações de Consolidado de Beneficiários (ICB) da **ANS (Agência Nacional de Saúde Suplementar)**.

O objetivo é garantir a qualidade e a governança dos dados de saúde suplementar, permitindo análises granulares por operadora, município e faixa etária.

## 📂 Estrutura do Projeto

```text
MeuPipeline_ANS/
├── camadas/            # Dados persistidos em formato Parquet (Bronze, Silver, Gold)
├── dados/              # Landing Zone para arquivos CSV brutos (PDA)
├── docs/               # Documentação técnica adicional
├── logs/               # Logs de execução e relatórios de Data Quality
├── notebooks/          # Notebooks para análise exploratória e prototipagem
├── scripts/            # Código produtivo (Configurações, Data Quality, ETL)
└── README.md           # Documentação do projeto
```

## 📊 Dicionário de Dados (Principais Campos)

| Coluna | Descrição |
| :--- | :--- |
| `ID_CMPT_MOVEL` | Mês de competência dos dados (AAAA-MM) |
| `CD_OPERADORA` | Código de registro da operadora na ANS |
| `NM_RAZAO_SOCIAL` | Nome da operadora de saúde |
| `MODALIDADE_OPERADORA` | Tipo de operadora (ex: Autogestão, Cooperativa Médica) |
| `NM_MUNICIPIO` | Nome do município do beneficiário |
| `TP_SEXO` | Sexo do beneficiário (M/F) |
| `DE_FAIXA_ETARIA` | Faixa etária do beneficiário |
| `DE_CONTRATACAO_PLANO` | Tipo de contratação (ex: Coletivo Empresarial, Individual) |
| `QT_BENEFICIARIO_ATIVO` | Quantidade de beneficiários ativos no período |
| `DT_CARGA` | Data em que os dados foram carregados no sistema da ANS |

## ⚙️ Tecnologias Utilizadas

- **Linguagem:** Python 3.x
- **Processamento:** Apache Spark (PySpark)
- **Formato de Dados:** Parquet (camadas internas) e CSV (saída Gold)

## 🚀 Como Executar

### 1. Pré-requisitos
Certifique-se de ter o Python instalado e as bibliotecas necessárias:
```bash
pip install pandas
```

### 2. Configuração do Ambiente
Coloque os arquivos extraídos do portal de dados abertos da ANS dentro da pasta `dados/`. O pipeline está preparado para ler arquivos com o padrão `pda-024-icb-*.csv`.

### 3. Execução do ETL
Execute o script principal para processar os dados:
```bash
python notebooks/01_criar_camadas.ipynb
```

## 🛠️ Etapas do Pipeline (Roadmap)

1.  **Ingestão:** Leitura dos arquivos CSV brutos com tratamento de encoding (UTF-8/ISO-8859-1) e separadores.
2.  **Limpeza:** Padronização de nomes de colunas e tratamento de valores nulos em campos críticos como `CD_PLANO`.
3.  **Transformação:** 
    - Conversão de tipos (ex: `QT_BENEFICIARIO_ATIVO` para inteiro).
    - Criação de colunas derivadas para facilitar filtros por ano/mês.
4.  **Carga:** Escrita dos dados processados em um formato otimizado para consulta (Data Warehouse ou arquivos Parquet).

## 📈 Possíveis Insights

- Distribuição de beneficiários por faixa etária no estado do Acre.
- Market share das operadoras por modalidade (Cooperativas vs Autogestão).
- Evolução da taxa de cancelamento (`QT_BENEFICIARIO_CANCELADO`) mês a mês.

---
**Fonte de Dados:** Portal de Dados Abertos - ANS