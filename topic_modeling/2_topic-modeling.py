# Databricks notebook source
# MAGIC %md
# MAGIC #### Install

# COMMAND ----------

!pip install nltk
!pip install -q bertopic
!pip install google-generativeai -q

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

import numpy as np
import re
import string
from bs4 import BeautifulSoup
from nltk.corpus import stopwords
import nltk

# Download stopwords (run once)
nltk.download('stopwords')
stop_words = set(stopwords.words('english'))

def clean_text(text, remove_pattern = None):
    if pd.isnull(text):
        return ""

    # Remove HTML tags
    text = BeautifulSoup(text, "html.parser").get_text()
    # Lowercase
    text = text.lower()
    # Remove punctuation
    text = text.translate(str.maketrans('', '', string.punctuation))
    # Remove digits
    text = re.sub(r'\d+', '', text)
    # Remove stopwords
    text = ' '.join([word for word in text.split() if word not in stop_words])
    if remove_pattern != None:
        text = re.sub(remove_pattern, ' ', text)
    # Remove extra whitespace
    text = re.sub(r'\s+', ' ', text).strip()
    return text


gdelt['text_clean'] = gdelt['text'].apply(lambda x: clean_text(x, r'syria|syrian|syrians'))
reliefweb['text_clean'] = reliefweb['text'].apply(lambda x: clean_text(x, r'syria|syrian|syrians'))
# gdelt['text_clean'] = gdelt['text'].apply(lambda x: clean_text(x))
# reliefweb['text_clean'] = reliefweb['text'].apply(lambda x: clean_text(x))

# COMMAND ----------

reliefweb_en = reliefweb[reliefweb['report_language'] == 'English']
reliefweb_en = reliefweb_en[reliefweb_en['text_clean'].str.len() > 0]
gdelt_en = gdelt[gdelt['text_clean'].str.len() > 0]
text = list(gdelt_en.text_clean) + list(reliefweb_en.text_clean)
print(len(text))

# COMMAND ----------

from bertopic import BERTopic

topic_model = BERTopic(nr_topics=30)
# topic_model = BERTopic()
topics, probs = topic_model.fit_transform(text)
topic_model.get_topic_info()

# COMMAND ----------

import pickle 
# with open(f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/topicmodel_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.pkl', 'wb') as f:
#     pickle.dump(topic_model, f)
with open(f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/topicmodel_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.pkl', 'rb') as f:
    topic_model = pickle.load(f)
topics, probs = topic_model.fit_transform(text)

# COMMAND ----------

gdelt_en['topic'] = topics[:len(gdelt_en)]
reliefweb_en['topic'] = topics[len(gdelt_en):]
gdelt_en['prob'] = probs[:len(gdelt_en)]
reliefweb_en['prob'] = probs[len(gdelt_en):]

# COMMAND ----------

# MAGIC %md
# MAGIC #### Model

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.dbutils import DBUtils

spark = SparkSession.builder.getOrCreate()
dbutils = DBUtils(spark)
# keys
key1 = dbutils.secrets.get(scope='openai_scope', key='gemini_key1')
key2 = dbutils.secrets.get(scope='openai_scope', key='gemini_key2')

# COMMAND ----------

import google.generativeai as genai
import os

# Gemini API key
os.environ["GOOGLE_API_KEY"] = key2
genai.configure(api_key=os.environ["GOOGLE_API_KEY"])

# Gemini model
model_name =  "gemini-1.5-flash"
model = genai.GenerativeModel(model_name)

# COMMAND ----------

THEMES = '1. government and security, 2. humanitarian and health, 3. agriculture and industry, 4. other'

# COMMAND ----------

from textwrap import dedent

# generating query
def format_news_prompt(document):
    return f"""
Directions:
1. For the provided news article, select a theme and give the reasoning from the following: {THEMES}.
2. Return the primary country the article takes place in.

News Article:
{document}


Answer in valid XML format:
<response>
<themes>themes</themes>
<reason>reason of your selection</reason>
<country>country</country>
</response>
"""



def format_report_prompt(document):
    return f"""
Directions:
For the provided report, select a theme and give the reasoning from the following: {THEMES}.

Report:
{document}


Answer in valid XML format:
<response>
<themes>themes</themes>
<reason>reason of your selection</reason>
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
                    reason_txt = root.find('reason').text
                    tag = {'country': cntry_txt, 'reason': reason_txt}
                    tag.update(themes_dct)
                except Exception as e:
                    print(e)
                    print('row', i)
                    tag = {'country': '', 'reason': '', 'None': 1}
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
                    reason_txt = root.find('reason').text
                    tag = {'reason': reason_txt}
                    tag.update(themes_dct)
                except Exception as e:
                    print(e)
                    print('row', i)
                    tag = {'reason': '', 'None': 1}
                    time.sleep(60)
            
        all_response.append(tag)
        
        if i%15 == 0:
            print('Completed 15 rows')
            time.sleep(60)
    
    all_response_df = pd.DataFrame(all_response)
    all_response_df = all_response_df.fillna(value=0) # filling in NA categories with 0
    df = pd.concat([df, all_response_df], axis=1)

    return df

# COMMAND ----------

# classify gdelt themes
gdelt2 = get_themes(gdelt_en, data_name='gdelt')

# COMMAND ----------

gov = ['1. government and security', 'government and security', '1. Government and security', 'Government and Security', 'Government and security']
hum = ['2. humanitarian and health', 'Humanitarian and health', 'humanitarian and health', '2. Humanitarian and health']
agr = ['3. agriculture and industry']
oth = ['other', 'Other']

gdelt2['Government-and-Security'] = gdelt2[gov].sum(axis=1)
gdelt2['Humanitarian-and-Health'] = gdelt2[hum].sum(axis=1)
gdelt2['Agriculture-and-Industry'] = gdelt2[agr].sum(axis=1)
gdelt2['Other'] = gdelt2[oth].sum(axis=1)
gdelt2 = gdelt2.drop(gov+hum+agr+oth, axis=1)

# COMMAND ----------

gdelt2.to_csv(f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/gdelt_topic_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv', index=False )

# COMMAND ----------

# classify reliefweb themes
time.sleep(60)
reliefweb2 = get_themes(reliefweb_en, data_name='reliefweb')

# COMMAND ----------

reliefweb2.columns

# COMMAND ----------

gov = ['1. government and security', '2. government and security', '1. Government and security']
hum = ['2. humanitarian and health', 'Humanitarian and health','1. humanitarian and health','humanitarian and health']
agr = ['3. agriculture and industry']
oth = ['None']

reliefweb2['Government-and-Security'] = reliefweb2[gov].sum(axis=1)
reliefweb2['Humanitarian-and-Health'] = reliefweb2[hum].sum(axis=1)
reliefweb2['Agriculture-and-Industry'] = reliefweb2[agr].sum(axis=1)
reliefweb2['Other'] = reliefweb2[oth].sum(axis=1)
reliefweb2 = reliefweb2.drop(gov+hum+agr+oth, axis=1)

# COMMAND ----------

reliefweb2.to_csv(f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/reliefweb_topic_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv', index=False )

# COMMAND ----------

