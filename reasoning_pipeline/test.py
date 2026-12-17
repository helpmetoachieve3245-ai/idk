from llm_gateway import LLM

llm = LLM(provider="gemini",api_key="AQ.Ab8RN6JsiyPx_3Q441IURU6HYM7BAPOw2UDTrNxAqsdroXaVOw")        # or grok, nvidia, openai...
print(llm.chat("what is 2+2").text)

from compacter import ConceptWeb

web = ConceptWeb("crispr.cweb", llm=llm)
report = web.ingest_source("https://en.wikipedia.org/wiki/CRISPR")   # URL, .pdf, .html, .md, .txt
print(report["coverage"], report["warnings"])

print(web.overview())                          # short gist plus main clusters
res = web.query("how does Cas9 find its target?", budget_chars=4000)
print(res.text)                                # facts with sources, ready to paste into any model's prompt
web.source_span(res.facts[0].id)               # exact original text behind a fact