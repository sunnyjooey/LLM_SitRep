# Databricks notebook source
# MAGIC %md
# MAGIC #### Install

# COMMAND ----------

%pip install google-generativeai -q

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Import

# COMMAND ----------

from config import CATALOG, EVENT_DATE_START, EVENT_DATE_END, COUNTRY

SCHEMA = '0_extract'
VOLUME = 'data3'

# COMMAND ----------

import pandas as pd

# data
gdelt = pd.read_csv(f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/gdelt_raw_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv' )
reliefweb = pd.read_csv(f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/reliefweb_raw_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv' )

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.dbutils import DBUtils

spark = SparkSession.builder.getOrCreate()
dbutils = DBUtils(spark)
# keys
key1 = dbutils.secrets.get(scope='openai_scope', key='gemini_key1')
key2 = dbutils.secrets.get(scope='openai_scope', key='gemini_key2')

# COMMAND ----------

# MAGIC %md
# MAGIC #### Model

# COMMAND ----------

import google.generativeai as genai
import os

# Gemini API key
os.environ["GOOGLE_API_KEY"] = key1
genai.configure(api_key=os.environ["GOOGLE_API_KEY"])

# Gemini model
model_name =  "gemini-2.5-flash"
model = genai.GenerativeModel(model_name)

# COMMAND ----------

from textwrap import dedent

# generating query
def format_news_prompt(document):
    return f"""
Directions:
1. Based on the Guidelines below, select up to two themes for the news article and give the reasoning.
2. Return the primary country the article takes place in.
3. If the article is about a significant violent event (violent conflict, multiple deaths, war, etc.), assign a severity score from 1 to 10 with 1 being the least severe and 10 being the most severe.

Guidelines: 
* 'Politics and Goverance' theme includes but is not limited to politics, governance, elections, judicial system, parliament.
* 'Peace and Security' theme includes but is not limited to safety and security, peacekeeping and peacebuilding, disaster management, recovery and reconstruction, war, violent conflict.
* 'Social Issues' theme includes but is not limited to human rights, education, gender issues, social inequality, social chesion, public trust, social justice, displacement and migration.
* 'Economy' theme includes but is not limited to inflation, taxes and tariffs, employment, economic growth, poverty.
* 'Food Security' theme includes but is not limited to food and nutrition, hunger, agriculture.
* 'Public Health' theme includes but is not limited to healthcare, public health, pandemic, disease.
* 'Climate and Environment' theme includes but is not limited to climate change, energy, natural resources, environmental issues.
* 'Humanitarian Operations' theme includes but is not limited to humitarian operations, humanitarian financing and funding.


News Article:
{document}


Answer in valid XML format:
<response>
<themes>themes</themes>
<reason>reason of your selection</reason>
<country>country</country>
<severity>severity score</severity>
</response>
"""



def format_report_prompt(document):
    return f"""
Directions:
1. Based on the Guidelines below, select up to two themes for the report and give the reasoning.
2. If the article is about a significant violent event (violent conflict, multiple deaths, war, etc.), assign a severity score from 1 to 10 with 1 being the least severe and 10 being the most severe.

Guidelines: 
* 'Politics and Goverance' theme includes but is not limited to politics, governance, elections, judicial system, parliament.
* 'Peace and Security' theme includes but is not limited to safety and security, peacekeeping and peacebuilding, disaster management, recovery and reconstruction, war, violent conflict.
* 'Social Issues' theme includes but is not limited to human rights, education, gender issues, social inequality, social chesion, public trust, social justice, displacement and migration.
* 'Economy' theme includes but is not limited to inflation, taxes and tariffs, employment, economic growth, poverty.
* 'Food Security' theme includes but is not limited to food and nutrition, hunger, agriculture.
* 'Public Health' theme includes but is not limited to healthcare, public health, pandemic, disease.
* 'Climate and Environment' theme includes but is not limited to climate change, energy, natural resources, environmental issues.
* 'Humanitarian Operations' theme includes but is not limited to humitarian operations, humanitarian financing and funding.


Report:
{document}


Answer in valid XML format:
<response>
<themes>themes</themes>
<reason>reason of your selection</reason>
<severity>severity score</severity>
</response>
"""

# COMMAND ----------

import time
import xml.etree.ElementTree as ET


def ask_gemini(prompt):
    # Generate content
    try:
        response = model.generate_content(prompt)
        return  response.text
    except Exception as e:
        print(f"Error during content generation: {e}")


def get_themes(df, data_name='gdelt'):
    # parse themes into dictionary
    def parse_themes(txt):
        if txt != None:
            themes_txt = txt.replace(',', ';')
            themes_lst = themes_txt.split(';')
            themes_lst = [elem.strip() for elem in themes_lst]
            themes_dct = {key:1 for key in themes_lst}
        else:
            themes_dct = {'None':1}
        return themes_dct

    all_response = []
    for i, row in df.iterrows():
        if data_name == 'gdelt':
            response = ask_gemini(format_news_prompt(str(row['text'])))
            if response == None:
                time.sleep(60)
                response = ask_gemini(format_news_prompt(str(row['text'])))
            else:
                try:
                    # parse
                    response = response.strip('\n').strip('`').strip('xml')
                    root = ET.fromstring(response)
                    themes_dct = parse_themes(root.find('themes').text)
                    cntry_txt = root.find('country').text
                    severity_txt = root.find('severity').text
                    reason_txt = root.find('reason').text
                    tag = {'country': cntry_txt, 'severity': severity_txt, 'reason': reason_txt}
                    tag.update(themes_dct)
                except Exception as e:
                    print(e)
                    print('row', i)
                    tag = {'country': '', 'severity': '', 'reason': '', 'None': 1}
                    time.sleep(60)

        # reliefweb
        else:
            txt = f'{row["title"]} {row["text"]}'
            response = ask_gemini(format_report_prompt(txt))
            if response == None:
                time.sleep(60)
                response = ask_gemini(format_report_prompt(txt))
            else:
                try:
                    # parse
                    response = response.strip('\n').strip('`').strip('xml')
                    root = ET.fromstring(response)
                    themes_dct = parse_themes(root.find('themes').text)
                    severity_txt = root.find('severity').text
                    reason_txt = root.find('reason').text
                    tag = {'severity': severity_txt, 'reason': reason_txt}
                    tag.update(themes_dct)
                except Exception as e:
                    print('HERE', e)
                    print('row', i)
                    tag = {'severity': '', 'reason': '', 'None': 1}
                    time.sleep(60)
            
        all_response.append(tag)
        
        if i%10 == 0:
            print('Completed 10 rows')
            time.sleep(60)
    
    all_response_df = pd.DataFrame(all_response)
    all_response_df = all_response_df.fillna(value=0) # filling in NA categories with 0
    df = pd.concat([df, all_response_df], axis=1)

    return df

# COMMAND ----------

# classify gdelt themes
gdelt2 = get_themes(gdelt, data_name='gdelt')

# COMMAND ----------

gdelt2.to_csv(f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/gdelt_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv', index=False )

# COMMAND ----------

# classify reliefweb themes
time.sleep(60)
reliefweb2 = get_themes(reliefweb, data_name='reliefweb')

# COMMAND ----------

reliefweb2.to_csv(f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/reliefweb_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv', index=False )

# COMMAND ----------

