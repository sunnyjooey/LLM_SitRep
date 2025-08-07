# Databricks notebook source
# MAGIC %md
# MAGIC ### Global variables

# COMMAND ----------

from config import CATALOG, EVENT_DATE_START, EVENT_DATE_END, START_YEAR, END_YEAR, COUNTRY, CRD_COUNTRY_KEY, WB_COUNTRY_KEY, COUNTRY_CODE_LST, COUNTRY_RW

SCHEMA = '0_extract'
VOLUME = 'data3'

# COMMAND ----------

import datetime as dt
import pandas as pd

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Warehouse

# COMMAND ----------

from pyspark.sql.functions import to_date, col
from pyspark.sql import SparkSession
from pyspark.dbutils import DBUtils

spark = SparkSession.builder.getOrCreate()
dbutils = DBUtils(spark)

database_host = dbutils.secrets.get(scope='warehouse_scope', key='database_host')
database_port = dbutils.secrets.get(scope='warehouse_scope', key='database_port')
user = dbutils.secrets.get(scope='warehouse_scope', key='user')
password = dbutils.secrets.get(scope='warehouse_scope', key='password')

database_name_crd = "UNDP_DW_CRD"
database_name_wb = "UNDP_CRD_CO_DW"

# COMMAND ----------

# MAGIC %md
# MAGIC ### ACLED

# COMMAND ----------

# connect to DWH
table = "dbo.CRD_ACLED"
url = f"jdbc:sqlserver://{database_host}:{database_port};databaseName={database_name_crd};"

acled_all = (spark.read
      .format("com.microsoft.sqlserver.jdbc.spark")
      .option("url", url)
      .option("dbtable", table)
      .option("user", user)
      .option("password", password)
      .load()
    )  

# COMMAND ----------

# filter acled data
def filter_acled_data(df, cnty_key, date_start, date_end):
    # filter to country
    df = df.filter(df.CountryFK==cnty_key)

    # filter time
    df = df.withColumn('TimeFK_Event_Date', col('TimeFK_Event_Date').cast('string'))
    df = df.withColumn('TimeFK_Event_Date', to_date(col('TimeFK_Event_Date'), "yyyyMMdd"))
    df = df.filter((df.TimeFK_Event_Date >= dt.datetime.strptime(date_start, '%Y-%m-%d').date()) & (df.TimeFK_Event_Date <= dt.datetime.strptime(date_end, '%Y-%m-%d').date()))
    
    # Convert to pandas dataframe
    df = df.toPandas()

    return df

# COMMAND ----------

# fetch
acled = filter_acled_data(acled_all, CRD_COUNTRY_KEY, EVENT_DATE_START, EVENT_DATE_END)

# COMMAND ----------

# creating a textual column (summary) with all the features wrapped into text
def wrap_acled_text(row):
    """
    Create a concise text summary for an ACLED event row.
    """
    summary = (
        f"On {row['TimeFK_Event_Date']}, a {row['ACLED_DisorderType']} event of type '{row['ACLED_Event_Type']} - {row['ACLED_Event_SubType']}' "
        f"occurred in {row['ACLED_Location']}, {row['ACLED_Admin1']}, {COUNTRY}. "
        f"The event involved {row['ACLED_Actor1']}, a type of {row['ACLED_Inter1']}, {'and ' + row['ACLED_Actor2'] if pd.notna(row['ACLED_Actor2']) else ''}{', a type of ' + row['ACLED_Inter2'] if pd.notna(row['ACLED_Inter2']) else ''}, "
        f"with {row['ACLED_Fatalities']} reported fatalities. "
        f"{'Civilians were targeted. ' if row['ACLED_CivilianTargeting'] else ''}"
        #f"Notes: {row['notes']}. "
        f"Source: {row['ACLED_Source']}."
    )
    return summary

# cycle through
summaries = []
for index, row in acled.iterrows():
    wrapped_text = wrap_acled_text(row)
    summaries.append(wrapped_text)
acled['text'] = summaries
acled['country'] = COUNTRY

# COMMAND ----------

# save in volume
acled.to_csv(f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/acled_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv', index=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### World Bank

# COMMAND ----------

COUNTRY

# COMMAND ----------

# for connecting to DWH
wbdf_str = "CRD_CO_WorldBank_Data"
wbdim_str = "CRD_CO_WorldBank_DimSeries"
url_wb = f"jdbc:sqlserver://{database_host}:{database_port};databaseName={database_name_wb};"

# COMMAND ----------

wbdf = (spark.read
  .format("com.microsoft.sqlserver.jdbc.spark")
  .option("url", url_wb)
  .option("dbtable", wbdf_str)
  .option("user", user)
  .option("password", password)
  .load()
)

# COMMAND ----------

wbdim = (spark.read
  .format("com.microsoft.sqlserver.jdbc.spark")
  .option("url", url_wb)
  .option("dbtable", wbdim_str)
  .option("user", user)
  .option("password", password)
  .load()
)

# COMMAND ----------

# mapping of indicator ID to name
indic = {
    '6.0.GDP_current': 'GDP (current US$)',
    '6.0.GDP_growth': 'GDP growth (annual %)',
    'FP.CPI.TOTL.ZG': 'Inflation, consumer prices (annual %)',
    '9.0.Unemp.All': 'Unemployed (%)',
    'MS.MIL.XPND.GD.ZS': 'Military expenditure (% of GDP)'
}

# COMMAND ----------

# filter to just needed indicators
wbdim = wbdim.filter(col('Series_Id').isin([k for k in indic.keys()]))

# COMMAND ----------

# merge indicator data and names
wbdf = wbdf.join(wbdim, on=wbdf.SeriesFK==wbdim.Series_Key, how='inner')

# COMMAND ----------

# filter by country and year
wb = wbdf.filter(wbdf.CountryFK==WB_COUNTRY_KEY).filter(wbdf.Data_Date>=START_YEAR).filter(wbdf.Data_Date<=END_YEAR)
# convert to pandas
wb = wb.toPandas()
# Sorting by year in ascending order
wb.sort_values(by=["Series_Id", "Data_Date"], ascending=False, inplace=True)
# round the data here
wb['Data_Value'] = wb['Data_Value'].astype(float).round(2)
# make data wide
wb = wb[['Data_Value', 'Data_Date', 'Series_Name']].pivot(index='Data_Date', columns='Series_Name', values='Data_Value').reset_index()
# add country name
wb['Country'] = COUNTRY

# COMMAND ----------

# create text column for data
def wrap_wb_text(row, prev_row):
    # Handle missing values gracefully
    def safe_get(dictionary, key, default=0):
        value = dictionary.get(key, default)
        return value if pd.notna(value) and value is not None else 'NA'

    def calculate_change(current, previous):
        if previous != 'NA' and pd.notna(previous) and previous != 0:  # Avoid division by zero
            try:
                change = ((current - previous) / previous) * 100
                sign = "+" if change > 0 else "-"
                return f" ({sign}{abs(change):.1f}% change)"
            except:
                return " (No change data available)"
        return " (No change data available)"

    summary = (
        f"In {safe_get(row, 'Data_Date')}, {COUNTRY}'s economic indicators were as follows: "
        f"GDP was ${safe_get(row, 'GDP (current US$)', 'NA')} {calculate_change(safe_get(row, 'GDP (current US$)', 0), safe_get(prev_row, 'GDP (current US$)', 0))}, "
        f"with an annual growth rate of {safe_get(row, 'GDP growth (annual %)', 'NA')}% {calculate_change(safe_get(row, 'GDP growth (annual %)', 0), safe_get(prev_row, 'GDP growth (annual %)', 0))}. "
        f"Inflation stood at {safe_get(row, 'Inflation, consumer prices (annual %)', 'NA')}% {calculate_change(safe_get(row, 'Inflation, consumer prices (annual %)', 0), safe_get(prev_row, 'Inflation, consumer prices (annual %)', 0))}, "
        f"and the unemployment rate was {safe_get(row, 'Unemployed (%)', 'NA')}% {calculate_change(safe_get(row, 'Unemployed (%)', 0), safe_get(prev_row, 'Unemployed (%)', 0))}. "
        f"Military expenditure accounted for {safe_get(row, 'Military expenditure (% of GDP)', 'NA')}% of GDP {calculate_change(safe_get(row, 'Military expenditure (% of GDP)', 0), safe_get(prev_row, 'Military expenditure (% of GDP)', 0))}."
    )
    return summary


# Apply the function to each row
wb['text'] = wb.apply(lambda row:
    wrap_wb_text(row, wb[wb['Country'] == row['Country']].shift(1).iloc[row.name].to_dict()), axis=1)

# COMMAND ----------

# save to volume
wb.to_csv(f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/worldbank_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv', index=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### GDELT

# COMMAND ----------

!pip install gdelt
!pip install git+https://github.com/codelucas/newspaper.git
!pip install lxml_html_clean
!pip install geopandas
!pip install ipython-autotime
!pip install fiona
%load_ext autotime
!pip install requests
!pip install newspaper3k
!pip install lxml-html-clean

# COMMAND ----------

import gdelt, time
import geopandas
from datetime import datetime, timedelta
import contextlib
import io
import requests
from newspaper import Article
from lxml.html.clean import clean_html

# COMMAND ----------

# get gdelt data and scrape the articles

def get_gdelt_data(country_code_lst, start_date, end_date):
    start_time = time.time()
    gd = gdelt.gdelt()
    
    # Initialize the GDELT client
    gdelt_client = gdelt.gdelt(version=2)

    # Define start and end dates - if we want that for testing
    start_date = datetime.strptime(start_date, '%Y-%m-%d')
    end_date = datetime.strptime(end_date, '%Y-%m-%d')

    all_events = pd.DataFrame()

    # Loop through each day
    current_date = start_date
    while current_date < end_date:
        next_date = current_date + timedelta(days=1)  # Move to the next day
        current_date_str = current_date.strftime('%Y%m%d')
        next_date_str = next_date.strftime('%Y%m%d')

        try:
            # Query for events for the specific day
            with contextlib.redirect_stdout(io.StringIO()):
                events = gdelt_client.Search(
                    [current_date_str, next_date_str],
                    table='events',
                    output='gpd',
                    normcols=True,
                    coverage=False
                )
        except Exception as e:
            print(f"Data missing for day starting on {current_date_str}: {e}")
            current_date = next_date
            continue

        # Filter for events in the specified countries
        filtered_events = events[
            (events['actor1geocountrycode'].isin(country_code_lst)) |
            (events['actor1countrycode'].isin(country_code_lst)) |
            (events['actor2geocountrycode'].isin(country_code_lst)) |
            (events['actor2countrycode'].isin(country_code_lst)) |
            (events['actiongeocountrycode'].isin(country_code_lst))
        ]

        # Concatenate filtered events to the main DataFrame
        all_events = pd.concat([all_events, filtered_events], ignore_index=True)

        # Advance to the next day
        current_date = next_date
 
    all_events.drop_duplicates(subset='globaleventid', keep='first', inplace=True)
    all_events.drop_duplicates(subset='sourceurl', keep='first', inplace=True)
    all_events.reset_index(drop=True, inplace=True) 

    all_events = all_events[['globaleventid', 'sqldate', 'monthyear', 'year',
        'actor1code', 'actor1name', 'actor1countrycode', 'actor1knowngroupcode',
        'actor1ethniccode', 'actor1religion1code', 'actor1religion2code',
        'actor2code','actor2name', 'actor2countrycode', 'actor2ethniccode', 'actor2religion1code', 'actor2religion2code',
        'actor2type1code', 'eventcode', 'cameocodedescription',
        'quadclass', 'goldsteinscale', 'nummentions', 'numsources',
        'numarticles', 'avgtone', 'actor1geotype', 'actor1geofullname',
        'actor1geocountrycode', 'actor1geoadm1code', 'actor1geoadm2code',
        'actor1geolat', 'actor1geolong', 'actor1geofeatureid', 'actor2geotype',
        'actor2geofullname', 'actor2geocountrycode', 'actor2geoadm1code', 'actiongeocountrycode', 'sourceurl']]

    # inform message
    end_time = time.time()
    print(f'========= Fetching GDELT events complete with {len(all_events)} events in total in', round((end_time - start_time) / 60, 2), 'minutes. ==========')
    print('=========> Moving to the next step: Srapping')

    start_time = time.time()
    # scrapping
    articles = []
    ids = []
    dates = []
    for i in range(len(all_events)):
        url = all_events['sourceurl'][i]
        id = all_events['globaleventid'][i]
        date = all_events['sqldate'][i]
        article = Article(url)
        try:
            article.download()
            article.parse()
            article_text = article.text
            articles.append(article_text)
            ids.append(id)
            dates.append(date)
        except:
            continue

    texts = pd.DataFrame(zip(dates, ids, articles))

    # adding texts to the df
    texts.rename(columns={0: 'date', 1: 'globaleventid', 2: 'text'}, inplace=True)
    final = pd.merge(all_events, texts[['globaleventid', 'text']], on='globaleventid', how='left')

    # cleaning up
    final = final[~final['text'].isna()]
    final = final[~final['text'].duplicated()==True]
    final.reset_index(drop=True, inplace=True)
    final['database_source'] = 'GDELT'

    end_time = time.time()
    print('====> Finished scraping after:', round((end_time - start_time) / 60, 2), 'minutes.')

    return final


# COMMAND ----------

gdeltdata = get_gdelt_data(COUNTRY_CODE_LST, EVENT_DATE_START, EVENT_DATE_END)

# COMMAND ----------

# save to volume
gdeltdata.to_csv(f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/gdelt_raw_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv', index=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### ReliefWeb

# COMMAND ----------

import requests
import pandas as pd
import datetime
from datetime import datetime

def get_report(primary_country, event_date_start, event_date_end, keywords=None):
    dated = True
    limit = 1000
    base_url = "https://api.reliefweb.int/v2/reports?appname=crd.admin@undp.org"
    date_object = datetime.strptime(event_date_start, '%Y-%m-%d')
    start = date_object.strftime('%Y-%m-%dT00:00:00+00:00')
    date_object = datetime.strptime(event_date_end, '%Y-%m-%d')
    end = date_object.strftime('%Y-%m-%dT00:00:00+00:00')
    filters = [] 
    disaster_type =  ''
    # Add filters if provided
    if primary_country:
        filters.append({
            "field": "primary_country",
            "value": primary_country
        })
    
    if disaster_type:
        filters.append({
            "field": "disaster_type.name",
            "value": None
        })
    source = ''
    if source:
        filters.append({
            "field": "source",
            "value": source
        })
    if dated:
        filters.append({
            "field": "date.created",
            "value":
                {
                "from": start,
                "to": end
                }
        })
    query = {
        # "appname": 'crd.admin@undp.org',
        "query": {
            "value": " ".join(keywords) if keywords else "",
            "operator": "AND",   
            "fields": ['body']
        },
        "filter": {
            "operator": "AND", 
            "conditions": filters
        },
        "limit": limit,
        'preset': 'latest'
    }
    print(query)
    print(base_url)
    # Make the request to the API
    response = requests.post(base_url, json=query)

    if response.status_code == 200:
        return response.json()
    else:
        print(f"Error: {response.status_code}, {response.text}")
        return None


all_reports = get_report(COUNTRY_RW, EVENT_DATE_START, EVENT_DATE_END)

# COMMAND ----------

def extract_reports(country_reports_raw):
    country_reports = []
    for reports in country_reports_raw:
        for i in range(len(reports['data'])):
            report_data = requests.get(reports['data'][i]['href']).json()
            report = report_data['data'][0]['fields']
            row = {'report_pk':report['id'],
                    'date':report['date']['created'],
                    'report_source': 'reliefweb',
                    'report_source_url': report['origin'] if 'origin' in report else None,
                    'title':report['title'],
                    'text':report['body'] if 'body' in report else None,
                    'report_link': report['source'][0]['href'] if 'source' in report else None,
                    'report_language': report['language'][0]['name'] if 'language' in report else None,
                    'theme':[d['name'] for d in report['theme']] if 'theme' in report else [],
                    'country': report['primary_country']['shortname'],
                    'report_country_code': report['primary_country']['iso3'],
                    'report_countries': [country['shortname'] for country in report['country']] if 'country' in report else [],
                    }
            country_reports.append(row)
    return country_reports

reliefweb = pd.DataFrame(extract_reports([all_reports]))

# COMMAND ----------

# save to volume
reliefweb.to_csv(f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/reliefweb_raw_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv', index=False)

# COMMAND ----------

