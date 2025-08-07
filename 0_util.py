# Databricks notebook source
# MAGIC %md
# MAGIC ### Data warehouse

# COMMAND ----------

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
# MAGIC ##### ACLED countries

# COMMAND ----------

url_crd = f"jdbc:sqlserver://{database_host}:{database_port};databaseName={database_name_crd};"
dimcountry = "dbo.DimCountry"

# country dimension
dimcountry = (spark.read
  .format("com.microsoft.sqlserver.jdbc.spark")
  .option("url", url_crd)
  .option("dbtable", dimcountry)
  .option("user", user)
  .option("password", password)
  .load()
)

display(dimcountry)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### WB countries

# COMMAND ----------

url_wb = f"jdbc:sqlserver://{database_host}:{database_port};databaseName={database_name_wb};"
wb_dimcountry = "CRD_CO_WorldBank_DimCountries"

wb_dimcountry = (spark.read
  .format("com.microsoft.sqlserver.jdbc.spark")
  .option("url", url_wb)
  .option("dbtable", wb_dimcountry)
  .option("user", user)
  .option("password", password)
  .load()
)

display(wb_dimcountry)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### ReliefWeb countries

# COMMAND ----------

import requests
import pandas as pd

def call_api(method, url, user=None):
    timeout = (1, 30)
    payload = user.json() if user else {}

    return requests.request(
        method,
        url,
        timeout=timeout,
        json=payload,
    )

# COMMAND ----------

countries = call_api("GET", "https://api.reliefweb.int/v1/countries?appname=crd.admin@undp.org&limit=300")
countries.json()

# COMMAND ----------

display(pd.DataFrame([country['fields'] for country in countries.json()['data']]).sort_values('name'))

# COMMAND ----------

# MAGIC %md
# MAGIC ##### GDELT countries

# COMMAND ----------

country_dict = {'Afghanistan': ['AFG', 'AF'],
 'Aland Islands': ['ALA', 'AX'],
 'Albania': ['ALB', 'AL'],
 'Algeria': ['DZA', 'DZ'],
 'American Samoa': ['ASM', 'AS'],
 'Andorra': ['AND', 'AD'],
 'Angola': ['AGO', 'AO'],
 'Anguilla': ['AIA', 'AI'],
 'Antigua and Barbuda': ['ATG', 'AG'],
 'Argentina': ['ARG', 'AR'],
 'Armenia': ['ARM', 'AM'],
 'Aruba': ['ABW', 'AW'],
 'Australia': ['AUS', 'AU'],
 'Austria': ['AUT', 'AT'],
 'Azerbaijan': ['AZE', 'AZ'],
 'Bahamas': ['BHS', 'BS'],
 'Bahrain': ['BHR', 'BH'],
 'Bangladesh': ['BGD', 'BD'],
 'Barbados': ['BRB', 'BB'],
 'Belarus': ['BLR', 'BY'],
 'Belgium': ['BEL', 'BE'],
 'Belize': ['BLZ', 'BZ'],
 'Benin': ['BEN', 'BJ'],
 'Bermuda': ['BMU', 'BM'],
 'Bhutan': ['BTN', 'BT'],
 'Bolivia': ['BOL', 'BO'],
 'Bosnia and Herzegovina': ['BIH', 'BA'],
 'Botswana': ['BWA', 'BW'],
 'Brazil': ['BRA', 'BR'],
 'British Virgin Islands': ['VGB', 'VG'],
 'Brunei Darussalam': ['BRN', 'BN'],
 'Bulgaria': ['BGR', 'BG'],
 'Burkina Faso': ['BFA', 'BF'],
 'Burundi': ['BDI', 'BI'],
 'Cambodia': ['KHM', 'KH'],
 'Cameroon': ['CMR', 'CM'],
 'Canada': ['CAN', 'CA'],
 'Cape Verde': ['CPV', 'CV'],
 'Cayman Islands': ['CYM', 'KY'],
 'Central African Republic': ['CAF', 'CF'],
 'Chad': ['TCD', 'TD'],
 'Chile': ['CHL', 'CL'],
 'China': ['CHN', 'CN'],
 'Columbia': ['COL', 'CO'],
 'Comoros': ['COM', 'KM'],
 'Democratic Republic of the Congo': ['COD', 'CD'],
 "People's Republic of the Congo": ['COG', 'CG'],
 'Cook Islands': ['COK', 'CK'],
 'Costa Rica': ['CRI', 'CR'],
 'Ivory Coast': ['CIV', 'CI'],
 'Croatia': ['HRV', 'HR'],
 'Cuba': ['CUB', 'CU'],
 'Cyprus': ['CYP', 'CY'],
 'Czech Republic': ['CZE', 'CZ'],
 'Denmark': ['DNK', 'DK'],
 'Djibouti': ['DJI', 'DJ'],
 'Dominica': ['DMA', 'DM'],
 'Dominican Republic': ['DOM', 'DO'],
 'Ecuador': ['ECU', 'EC'],
 'Egypt': ['EGY', 'EG'],
 'El Salvador': ['SLV', 'SV'],
 'Equatorial Guinea': ['GNQ', 'GQ'],
 'Eritrea': ['ERI', 'ER'],
 'Estonia': ['EST', 'EE'],
 'Ethiopia': ['ETH', 'ET'],
 'Faeroe Islands': ['FRO', 'FO'],
 'Falkland Islands': ['FLK', 'FK'],
 'Fiji': ['FJI', 'FJ'],
 'Finland': ['FIN', 'FI'],
 'France': ['FRA', 'FR'],
 'French Guiana': ['GUF', 'GF'],
 'French Polynesia': ['PYF', 'PF'],
 'Gabon': ['GAB', 'GA'],
 'Gambia': ['GMB', 'GM'],
 'Georgia': ['GEO', 'GE'],
 'Germany': ['DEU', 'DE'],
 'Ghana': ['GHA', 'GH'],
 'Gibraltar': ['GIB', 'GI'],
 'Greece': ['GRC', 'GR'],
 'Greenland': ['GRL', 'GL'],
 'Grenada': ['GRD', 'GD'],
 'Guadeloupe': ['GLP', 'GP'],
 'Guam': ['GUM', 'GU'],
 'Guatemala': ['GTM', 'GT'],
 'Guinea': ['GIN', 'GN'],
 'Guinea-Bissau': ['GNB', 'GW'],
 'Guyana': ['GUY', 'GY'],
 'Haiti': ['HTI', 'HT'],
 'Vatican City': ['VAT', 'VA'],
 'Honduras': ['HND', 'HN'],
 'Hong Kong': ['HKG', 'HK'],
 'Hungary': ['HUN', 'HU'],
 'Iceland': ['ISL', 'IS'],
 'India': ['IND', 'IN'],
 'Indonesia': ['IDN', 'ID'],
 'Iran': ['IRN', 'IR'],
 'Iraq': ['IRQ', 'IQ'],
 'Ireland': ['IRL', 'IE'],
 'Israel': ['ISR', 'IL'],
 'Italy': ['ITA', 'IT'],
 'Jamaica': ['JAM', 'JM'],
 'Japan': ['JPN', 'JP'],
 'Jordan': ['JOR', 'JO'],
 'Kazakhstan': ['KAZ', 'KZ'],
 'Kenya': ['KEN', 'KE'],
 'Kiribati': ['KIR', 'KI'],
 'North Korea': ['PRK', 'KP'],
 'South Korea': ['KOR', 'KR'],
 'Kuwait': ['KWT', 'KW'],
 'Kyrgyzstan': ['KGZ', 'KG'],
 'Laos': ['LAO', 'LA'],
 'Latvia': ['LVA', 'LV'],
 'Lebanon': ['LBN', 'LB'],
 'Lesotho': ['LSO', 'LS'],
 'Liberia': ['LBR', 'LR'],
 'Libya': ['LBY', 'LY'],
 'Liechtenstein': ['LIE', 'LI'],
 'Lithuania': ['LTU', 'LT'],
 'Luxembourg': ['LUX', 'LU'],
 'Macao': ['MAC', 'MO'],
 'Macedonia': ['MKD', 'MK'],
 'Madagascar': ['MDG', 'MG'],
 'Malawi': ['MWI', 'MW'],
 'Malaysia': ['MYS', 'MY'],
 'Maldives': ['MDV', 'MV'],
 'Mali': ['MLI', 'ML'],
 'Malta': ['MLT', 'MT'],
 'Marshall Islands': ['MHL', 'MH'],
 'Martinique': ['MTQ', 'MQ'],
 'Mauritania': ['MRT', 'MR'],
 'Mauritius': ['MUS', 'MU'],
 'Mayotte': ['MYT', 'YT'],
 'Mexico': ['MEX', 'MX'],
 'Micronesia': ['FSM', 'FM'],
 'Moldova': ['MDA', 'MD'],
 'Monaco': ['MCO', 'MC'],
 'Mongolia': ['MNG', 'MN'],
 'Montserrat': ['MSR', 'MS'],
 'Morocco': ['MAR', 'MA'],
 'Mozambique': ['MOZ', 'MZ'],
 'Myanmar': ['MMR', 'MM'],
 'Namibia': ['NAM'],
 'Nauru': ['NRU', 'NR'],
 'Nepal': ['NPL', 'NP'],
 'Netherlands': ['NLD', 'NL'],
 'New Caledonia': ['NCL', 'NC'],
 'New Zealand': ['NZL', 'NZ'],
 'Nicaragua': ['NIC', 'NI'],
 'Niger': ['NER', 'NE'],
 'Nigeria': ['NGA', 'NG'],
 'Niue': ['NIU', 'NU'],
 'Norfolk Island': ['NFK', 'NF'],
 'Northern Mariana Islands': ['MNP', 'MP'],
 'Norway': ['NOR', 'NO'],
 'Occupied Palestinian Territory': ['PSE', 'PS'],
 'Oman': ['OMN', 'OM'],
 'Pakistan': ['PAK', 'PK'],
 'Palau': ['PLW', 'PW'],
 'Panama': ['PAN', 'PA'],
 'Papua New Guinea': ['PNG', 'PG'],
 'Paraguay': ['PRY', 'PY'],
 'Peru': ['PER', 'PE'],
 'Philippines': ['PHL', 'PH'],
 'Pitcairn': ['PCN', 'PN'],
 'Poland': ['POL', 'PL'],
 'Portugal': ['PRT', 'PT'],
 'Puerto Rico': ['PRI', 'PR'],
 'Qatar': ['QAT', 'QA'],
 'Runion': ['REU', 'RE'],
 'Russia': ['RUS', 'RU'],
 'Rwanda': ['RWA', 'RW'],
 'Saint Helena': ['SHN', 'SH'],
 'Saint Kitts-Nevis': ['KNA', 'KN'],
 'Saint Lucia': ['LCA', 'LC'],
 'Saint Pierre and Miquelon': ['SPM', 'PM'],
 'Saint Vincent and the Grenadines': ['VCT', 'VC'],
 'Samoa': ['WSM', 'WS'],
 'San Marino': ['SMR', 'SM'],
 'Sao Tome and Principe': ['STP', 'ST'],
 'Saudi Arabia': ['SAU', 'SA'],
 'Senegal': ['SEN', 'SN'],
 'Serbia': ['SRB', 'RS'],
 'Seychelles': ['SYC', 'SC'],
 'Sierra Leone': ['SLE', 'SL'],
 'Singapore': ['SGP', 'SG'],
 'Slovakia': ['SVK', 'SK'],
 'Slovenia': ['SVN', 'SI'],
 'Solomon Islands': ['SLB', 'SB'],
 'Somalia': ['SOM', 'SO'],
 'South Africa': ['ZAF', 'ZA'],
 'Spain': ['ESP', 'ES'],
 'Sri Lanka': ['LKA', 'LK'],
 'Sudan': ['SDN', 'SD'],
 'Suriname': ['SUR', 'SR'],
 'Svalbard and Jan Mayen Islands': ['SJM', 'SJ'],
 'Swaziland': ['SWZ', 'SZ'],
 'Sweden': ['SWE', 'SE'],
 'Switzerland': ['CHE', 'CH'],
 'Syria': ['SYR', 'SY'],
 'Tajikistan': ['TJK', 'TJ'],
 'Tanzania': ['TZA', 'TZ'],
 'Thailand': ['THA', 'TH'],
 'Togo': ['TGO', 'TG'],
 'Tokelau': ['TKL', 'TK'],
 'Tonga': ['TON', 'TO'],
 'Trinidad and Tobago': ['TTO', 'TT'],
 'Tunisia': ['TUN', 'TN'],
 'Turkey': ['TUR', 'TR'],
 'Turkmenistan': ['TKM', 'TM'],
 'Turks and Caicos Islands': ['TCA', 'TC'],
 'Tuvalu': ['TUV', 'TV'],
 'Uganda': ['UGA', 'UG'],
 'Ukraine': ['UKR', 'UA'],
 'United Arab Emirates': ['ARE', 'AE'],
 'United Kingdom': ['GBR', 'GB'],
 'United States': ['USA', 'US'],
 'United States Virgin Islands': ['VIR', 'VI'],
 'Uruguay': ['URY', 'UY'],
 'Uzbekistan': ['UZB', 'UZ'],
 'Vanuatu': ['VUT', 'VU'],
 'Venezuela': ['VEN', 'VE'],
 'Vietnam': ['VNM', 'VN'],
 'Wallis and Futuna Islands': ['WLF', 'WF'],
 'Western Sahara': ['ESH', 'EH'],
 'Yemen': ['YEM', 'YE'],
 'Zambia': ['ZMB', 'ZM'],
 'Zimbabwe': ['ZWE', 'ZW']}

# COMMAND ----------

