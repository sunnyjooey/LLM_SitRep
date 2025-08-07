# Databricks notebook source
!pip install openai python-dotenv
!pip install azure-identity
!pip install fpdf

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from config import COUNTRY, CATALOG, EVENT_DATE_START, EVENT_DATE_END, START_YEAR, END_YEAR, COUNTRY, CRD_COUNTRY_KEY, WB_COUNTRY_KEY, COUNTRY_CODE_LST, COUNTRY_RW

SCHEMA = '1_query'
VOLUME = 'query3'

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.dbutils import DBUtils
 
spark = SparkSession.builder.getOrCreate()
dbutils = DBUtils(spark)
# keys
openai_key = dbutils.secrets.get(scope='ceha', key='openai_api_key')
openai_endpoint = dbutils.secrets.get(scope='ceha', key='openai_endpoint')

# COMMAND ----------

from openai import AzureOpenAI
import pandas as pd
 
# gets the API Key from environment variable AZURE_OPENAI_API_KEY
client = AzureOpenAI(api_key=openai_key,
    # https://learn.microsoft.com/azure/ai-services/openai/reference#rest-api-versioning
    api_version="2024-10-21",
    # https://learn.microsoft.com/azure/cognitive-services/openai/how-to/create-resource?pivots=web-portal#create-a-resource
    azure_endpoint=openai_endpoint,
)

# COMMAND ----------

df = pd.read_csv(f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/queried_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv')
country = COUNTRY.upper()

return_prompt = f"{country}, {EVENT_DATE_START} ~ {EVENT_DATE_END}\n"

themes = df['theme'].unique()
theme_summary = []

for theme in themes:
    themedf = df[df['theme'] == theme].iloc[-5:]
    themedf = themedf.sort_values(by='distances', ascending=False)

    main_prompt = """
    DIRECTIONS:
    Several news articles and reports related to the theme of {theme} in {country} were published recently. Your task is to extract and summarize the most significant and insightful information from these sources. Adhere to the following guidelines:

    1. **Synthesize Information**  
    - Group together related points from multiple articles instead of generating one bullet point per article.  
    - Create sub-themes that capture common insights across the articles. Use a short, descriptive title that synthesizes the content of the grouped bullet points.

    2. **Bullet Points and Source Grouping**  
    - For each sub-theme, generate multiple bullet points that detail the key insights.  
    - Directly after the bullet points for each sub-theme, include a grouped list of source URLs enclosed within `<sources>` and `<\sources>` tags. List all URLs that contributed to that sub-theme, separated by commas.

    3. **Factual Integrity**  
    - Only summarize and group information explicitly stated in the articles.
    - Do NOT generate any additional facts, figures, numbers, or details that are not present in the provided sources.

    4. **Strict Formatting**  
    - Your summary must follow this exact markdown structure (standard XML-like tag format for the sources):

        **Sub-theme 1 (Short Title)**
        - Bullet point 1 detail.
        - Bullet point 2 detail.
        <sources>https://example.com/source1, https://example.com/source2</sources>

        **Sub-theme 2 (Short Title)**
        - Bullet point 1 detail.
        - Bullet point 2 detail.
        <sources>https://example.com/source3</sources>

    Ensure that the final output strictly adheres to the formatting and content guidelines outlined above.


    THEME: 
    {theme}

    """

    article_prompt = """
    NEWS ARTICLE OR REPORT:
    {document}

    SOURCE URL:
    {url}

    """

    for index, row in themedf.iterrows():
        prompt = article_prompt.format(document=row['text'], url=row['source'])
        main_prompt += prompt


    completion = client.chat.completions.create(
        model="gpt-4o-cb", 
        messages=[
            {
                "role": "user",
                "content": main_prompt,
            },
        ],
    )

    theme = theme.upper()

    # for printing / checking
    return_prompt += f"\n\n{theme}\n"
    return_prompt += completion.choices[0].message.content
    # for parsing / saving
    theme_summary.append((theme, completion.choices[0].message.content))

# COMMAND ----------

print(return_prompt)

# COMMAND ----------

# from IPython.display import Markdown, display

# def render_markdown(text):
#     display(Markdown(text))
# render_markdown(return_prompt)

# COMMAND ----------

import re

def parse_text(text):
    """
    Returns three parallel lists:
        1. titles   – the **bold** sub‑theme headings
        2. bullets  – raw bullet‑block text (you can post‑process to split at '\n- ')
        3. links    – list‑of‑lists with all URLs for each sub‑theme
    """
    # ① match everything from the **title** up to, but not including, <sources>
    block_re = re.compile(
        r"\*\*(.*?)\*\*"          #   group‑1: sub‑theme title (lazy)
        r"\s*(.*?)\s*"            #   group‑2: bullet block (lazy, DOTALL)
        r"<sources>(.*?)</sources>",  # group‑3: inside <sources> … </sources>
        re.DOTALL
    )
    # ② extract the URLs inside <sources> (comma and/or space separated)
    url_re = re.compile(r"https?://[^\s,>]+")
    titles, bullets, all_links = [], [], []
    for title, body, src in block_re.findall(text):
        titles.append(title.strip())
        bullets.append(body.rstrip())          # keep raw bullets; split later if you want
        all_links.append(url_re.findall(src))  # returns a list of urls for this block

    return titles, bullets, all_links

final_df = pd.DataFrame()
for theme, summary in theme_summary:
    all_bold, all_remaining_text, all_links = parse_text(summary+'\n')
    size = len(all_bold)
    temp_df = pd.DataFrame({'country': [country]*size, 'date_range': [f'{EVENT_DATE_START} ~ {EVENT_DATE_END}']*size, 'theme': [theme]*size, 'sub_heading': all_bold, 'summary': all_remaining_text, 'source': all_links})
    #concatenate temp_df with final_df
    final_df = pd.concat([final_df, temp_df])


# COMMAND ----------

final_df['source'] = final_df['source'].apply(lambda x: "\n".join(x))

# COMMAND ----------

display(final_df)

# COMMAND ----------

from pyspark.sql import SparkSession
df = spark.createDataFrame(final_df)

# COMMAND ----------

df.write.mode("append").saveAsTable(f'{CATALOG}.2_generate.{COUNTRY}_themes2')

# COMMAND ----------

