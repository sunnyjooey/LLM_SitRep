### Automated Situational Analysis using LLMs

This repository implements an end-to-end pipeline for automated situational analysis using large language models (LLMs).  
  
It ingests data from multiple sources, filters it by time and context (country), organizes content into themes (or discovers topics), retrieves the most relevant information, and generates structured summaries suitable for dashboards, reports, or briefings. Automation configured through Databricks `Jobs`.

##### File descriptions
`config.py` - Central configuration file. 
* Time windows and filtering parameters.
* Must be updated before running the pipeline!

`0_util.py` - Shared utility functions.
* API and database connections
* Helper functions used across pipeline stages.

`1_data_extract.py` - Data ingestion and preprocessing stage. 
* Extracts text and numeric data from multiple sources.
* Filters content by time range and contextual relevance.
* Normalizes text and wraps numeric values for better LLM handling.

`2_categorize.py` - Theme classification stage. 
* Categorizes text into predefined themes using prompt-based LLM classification.
* Designed for use cases with known analytical categories.

`2_query.py` - Retrieval stage. 
* Embeds and indexes processed text.
* Retrieves the most relevant documents per theme using semantic search.
* Feeds high-signal content into the generation step.

`3_generate.py` - Generation stage.
* Produces concise, structured summaries per theme.
* Outputs text formatted for dashboarding or report generation.
* Designed to plug into downstream visualization or reporting workflows

`topic_model/` - Optional alternative to predefined themes.
* Performs topic modeling to identify prominent themes directly from the data.
* Useful when analytical categories are not known in advance.
* Can replace or complement 2_categorize.py.

##### Use cases
Automated situational awareness  
Crisis and humanitarian analysis  
Policy and operational briefings  
Dashboard and report generation pipelines
