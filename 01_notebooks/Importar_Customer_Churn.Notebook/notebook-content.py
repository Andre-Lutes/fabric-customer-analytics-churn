# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # Customer Analytics & Churn Prediction
# **Projeto 02 · Importação do relatório Power BI**
# 
# Execute tudo uma vez em **fabric-customer-analytics-churn**. A primeira célula de código contém a definição compactada das três páginas. A segunda procura o modelo **sm_customer_churn** e cria um relatório novo. Se o nome já existir, preserva o relatório anterior. Não treina modelos nem grava dados no Lakehouse.
# 
# **EN** · Run all in the target workspace to create the report using the existing semantic model. Existing reports are preserved. No training or Lakehouse writes.
# 
# <details><summary>CY25SU12 • Microsoft fabric-samples (MIT)</summary>
# 
#     MIT License
# 
#     Copyright (c) Microsoft Corporation.
# 
#     Permission is hereby granted, free of charge, to any person obtaining a copy
#     of this software and associated documentation files (the "Software"), to deal
#     in the Software without restriction, including without limitation the rights
#     to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
#     copies of the Software, and to permit persons to whom the Software is
#     furnished to do so, subject to the following conditions:
# 
#     The above copyright notice and this permission notice shall be included in all
#     copies or substantial portions of the Software.
# 
#     THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
#     IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
#     FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
#     AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
#     LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
#     OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
#     SOFTWARE
# 
# </details>


# CELL ********************

report_payload = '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'


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cria apenas um relatório novo no workspace atual | Create one new report only
import base64, json, zlib
import sempy.fabric as fabric

workspace = str(fabric.get_workspace_id())
expected_workspace = "b8f1ea28-0d19-4ae5-81cc-7b3ad1c5cea1"
model_name = "sm_customer_churn"
report_name = "Customer Analytics & Churn Prediction"
if workspace.lower() != expected_workspace:
    raise RuntimeError("Abra o notebook no workspace fabric-customer-analytics-churn.")
client = fabric.FabricRestClient()
root = f"/v1/workspaces/{workspace}"

def find_items(kind, name):
    url = f"{root}/items?type={kind}"
    found = []
    while url:
        response = client.get(url)
        response.raise_for_status()
        body = response.json()
        found.extend(item for item in body["value"] if item["displayName"].casefold() == name.casefold())
        url = body.get("continuationUri")
    return found

models = find_items("SemanticModel", model_name)
if len(models) != 1:
    raise RuntimeError("Esperava encontrar exatamente um modelo sm_customer_churn. Confira o nome e as permissões.")
model_id = models[0]["id"]
existing = find_items("Report", report_name)
if existing:
    print("Já existe um relatório com esse nome. Nenhum item foi alterado.")
    report_id = existing[0]["id"]
else:
    # Somente arquivos JSON do relatório | Report JSON only
    files = json.loads(zlib.decompress(base64.b64decode(report_payload)))
    files["definition.pbir"]["datasetReference"] = {"byConnection":{"connectionString":f"semanticmodelid={model_id}"}}
    parts = [{"path":path,"payloadType":"InlineBase64",
              "payload":base64.b64encode(json.dumps(content,ensure_ascii=False).encode()).decode()}
             for path,content in files.items()]
    print("Criando relatório para", model_name, "com", len(parts), "arquivos.")
    response = client.post(root+"/reports", json={"displayName":report_name,
                           "definition":{"parts":parts}}, lro_wait=True)
    response.raise_for_status()
    report_id = response.json().get("id") if response.content else None
    if not report_id:
        matches = find_items("Report", report_name)
        report_id = matches[0]["id"] if matches else None
if report_id:
    print("Abrir relatório", f"https://app.powerbi.com/groups/{workspace}/reports/{report_id}")
else:
    print("Confira o status no workspace antes de repetir a execução.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
