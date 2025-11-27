# Análise de Criminalidade (SSP-SP) - Projeto End-to-End

![Status](https://img.shields.io/badge/Status-Em_Desenvolvimento-yellow)
![Python](https://img.shields.io/badge/Python-3.10+-blue)
![SQL](https://img.shields.io/badge/SQL-MySQL-orange)
![Power BI](https://img.shields.io/badge/PowerBI-Desktop-yellow)

> **Resumo:** Um projeto de dados ponta-a-ponta (E2E) que extrai dados públicos de segurança de São Paulo, aplica auditoria de qualidade e constrói inteligência analítica.

**Status do Projeto:** Em Desenvolvimento
**Momento Atual:** Recorte amostral do município de Campinas


## 1. Objetivos do Projeto
Este projeto tem um **duplo objetivo**, simulando um ambiente corporativo real onde o analista atua tanto na engenharia quanto na inteligência do dado:

### A. Engenharia de Dados (ETL)
Construir um pipeline automatizado para extrair dados do portal da SSP-SP, tratá-los em memória (evitando I/O desnecessário em disco), padronizá-los e carregá-los em um Data Warehouse local (MySQL).

### B. Análise de Dados & BI
Utilizar os dados tratados para responder perguntas e gerar insights, focando em:
* **Análise Descritiva:** Evolução histórica das taxas de criminalidade por município (primeiro recorte focado no município de Campinas/SP).
* **Governança:** Auditoria de integridade e definição de regras de negócio.
* **Correlação (Futuro):** Cruzamento com indicadores socioeconômicos (PIB/IBGE).



## 2. Governança e Qualidade de Dados (Destaques)
Antes da visualização, foi realizada uma etapa de **Avaliação da Qualidade dos Dados** (documentada em [`docs/Qualidade_dos_Dados_Campinas.pdf`](./docs/Qualidade_dos_Dados_Campinas.pdf)), resultando em decisões críticas para a modelagem:

* **Auditoria de Chave Primária:** Identificou-se que o campo `NUM_BO` **não é único**. A numeração reinicia por Delegacia e Ano.
    * *Solução:* Criação de uma **Chave Composta** (`NUM_BO` + `DATA_OCORRENCIA` + `DELEGACIA`) para garantir a contagem distinta de eventos reais.
* **Mitigação de Viés Temporal:** Detectou-se que **28,38%** dos registros possuem horário `NULL`.
    * *Decisão:* A análise de "Horários Críticos" foi excluída do escopo inicial para evitar viés de seleção. O foco analítico será na Sazonalidade (Dia/Mês/Ano).
* **Tratamento de Privacidade:** Cerca de **13,26%** dos dados possuem coordenadas geoespaciais vedadas (zeradas).
    * *Estratégia:* Estes dados compõem o volume total, mas são tecnicamente excluídos dos mapas de calor (Clusterização) para manter a precisão geográfica.



## 3. Arquitetura do Pipeline (ETL)

O processo segue o fluxo clássico de **Extract, Transform, Load**:

1.  **Extração (E):**
    * Script: `conexaocombanco.py`
    * Técnica: Conexão via `requests` ao portal da SSP. Os arquivos `.xlsx` são processados **diretamente em memória** (via `io.BytesIO`), sem salvar arquivos temporários no disco, otimizando a performance.
2.  **Transformação (T):**
    * Ferramenta: `Pandas`.
    * Ações: Unificação de DataFrames mensais, tipagem de dados e normalização de nomes de colunas (remoção de acentos/caracteres especiais) para alinhamento com o Schema do MySQL.
3.  **Carga (L):**
    * Ferramenta: `SQLAlchemy`.
    * Destino: Data Warehouse local (MySQL/MariaDB via XAMPP). A inserção é feita em *chunks* (lotes) para garantir performance de escrita.

### Segurança
Credenciais sensíveis (Host, User, Password) são gerenciadas via variáveis de ambiente (`.env`), garantindo que nenhuma senha seja exposta no repositório (Good Practice).



## 4. Como Executar o Projeto

### Pré-requisitos
* Python 3.10+
* Git
* XAMPP (ou servidor MySQL ativo)

### Passo a Passo

```bash
# 1. Clone o repositório
git clone [https://github.com/edsonmochila42/analise-crimes-sp.git](https://github.com/edsonmochila42/analise-crimes-sp.git)
cd analise-crimes-sp

# 2. Configuração do Ambiente Virtual
# Windows:
python -m venv venv
.\venv\Scripts\activate
# Linux/Mac:
# python3 -m venv venv
# source venv/bin/activate

# 3. Instale as dependências
pip install -r requirements.txt

# 4. Configure seu "cofre" de senhas
# Crie um arquivo .env na raiz do projeto com a seguinte estrutura:

DB_USER=seu_usuário
DB_PASSWORD=sua_senha_do_banco
DB_HOST=localhost
DB_PORT=3306
DB_NAME=ssp_crimes_db
DB_TABLE=ocorrencias