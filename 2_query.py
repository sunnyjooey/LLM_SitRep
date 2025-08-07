# Databricks notebook source
# MAGIC %md
# MAGIC #### Install

# COMMAND ----------

!pip install sentence-transformers faiss-cpu pandas numpy -q

# COMMAND ----------

# MAGIC %pip install --upgrade typing_extensions sentence-transformers -q

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Import

# COMMAND ----------

from config import CATALOG, EVENT_DATE_START, EVENT_DATE_END, COUNTRY

SCHEMA_IN = '0_extract'
VOLUME_IN = 'data3'
SCHEMA_OUT1 = '1_query'
VOLUME_OUT1 = 'encoding3'
SCHEMA_OUT2 = '1_query'
VOLUME_OUT2 = 'query3'

# COMMAND ----------

# Pandas DataFrame paths
csv_paths = {
    "gdelt": f'/Volumes/{CATALOG}/{SCHEMA_IN}/{VOLUME_IN}/{"gdelt"}_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv',
    "acled": f'/Volumes/{CATALOG}/{SCHEMA_IN}/{VOLUME_IN}/{"acled"}_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv',
    "reliefweb": f'/Volumes/{CATALOG}/{SCHEMA_IN}/{VOLUME_IN}/{"reliefweb"}_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv',
    "worldbank": f'/Volumes/{CATALOG}/{SCHEMA_IN}/{VOLUME_IN}/{"worldbank"}_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv'
}

# embedding file paths
embed_paths = {
    "gdelt": f'/Volumes/{CATALOG}/{SCHEMA_OUT1}/{VOLUME_OUT1}/{"gdelt"}_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}_embeddings.index',
    "acled": f'/Volumes/{CATALOG}/{SCHEMA_OUT1}/{VOLUME_OUT1}/{"acled"}_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}_embeddings.index',
    "reliefweb": f'/Volumes/{CATALOG}/{SCHEMA_OUT1}/{VOLUME_OUT1}/{"reliefweb"}_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}_embeddings.index',
    "worldbank": f'/Volumes/{CATALOG}/{SCHEMA_OUT1}/{VOLUME_OUT1}/{"worldbank"}_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}_embeddings.index'
}

# COMMAND ----------

import pandas as pd
 
gdelt = pd.read_csv(csv_paths['gdelt'])
reliefweb = pd.read_csv(csv_paths['reliefweb'])
worldbank = pd.read_csv(csv_paths['worldbank'])
acled = pd.read_csv(csv_paths['acled'])

# COMMAND ----------

# MAGIC %md
# MAGIC #### Encoding

# COMMAND ----------

# encoding
import numpy as np
from sentence_transformers import SentenceTransformer
import faiss

def creat_embedding(data, filename):
    # Load the pre-trained embedding model
    embedding_model = SentenceTransformer('sentence-transformers/all-MiniLM-L6-v2')

    # Example wrapped data (replace with your actual wrapped text)
    df = data

    # Convert the text data into embeddings
    df['text'].fillna('', inplace=True)
    df['Embeddings'] = df['text'].apply(lambda text: embedding_model.encode(text))

    # Convert embeddings into numpy array for FAISS storage
    embeddings_matrix = np.vstack(df['Embeddings'].values)

    # Create a FAISS index for efficient retrieval
    dimension = embeddings_matrix.shape[1]  # Dimension of embeddings
    data_index = faiss.IndexFlatL2(dimension)  # L2 (Euclidean) distance index
    data_index.add(embeddings_matrix)

    # Save the FAISS index for future use
    faiss.write_index(data_index, filename)

    print("Embeddings created and stored successfully!")

# COMMAND ----------

"""
Run this only once!
"""
creat_embedding(data=gdelt, filename=embed_paths['gdelt'])
creat_embedding(data=reliefweb, filename=embed_paths['reliefweb'])
creat_embedding(data=worldbank, filename=embed_paths['worldbank'])
creat_embedding(data=acled, filename=embed_paths['acled'])

# COMMAND ----------

# MAGIC %md
# MAGIC ### QUERYING
# MAGIC

# COMMAND ----------

import numpy as np
import os
from sentence_transformers import SentenceTransformer
import faiss

# Load embedding model
embedding_model = SentenceTransformer('sentence-transformers/all-MiniLM-L6-v2')

def load_faiss_index(index_path):
    """Load FAISS index"""
    if os.path.exists(index_path):
        return faiss.read_index(index_path)
    else:
        raise FileNotFoundError(f"Index file not found: {index_path}")

def load_pandas_df(df_path):
    """Load Pandas DataFrame"""
    if os.path.exists(df_path):
        return pd.read_pickle(df_path)
    else:
        raise FileNotFoundError(f"Data file not found: {df_path}")


# COMMAND ----------

def search_dataset(dataset_name, query_text, themes, top_k_each=5):
    """Search FAISS index and retrieve matching documents."""
    index_path = embed_paths[dataset_name] 
    df_path = csv_paths[dataset_name] 

    if not index_path or not df_path:
        raise ValueError(f"Invalid dataset name: {dataset_name}")

    # Load FAISS index and data
    index = load_faiss_index(index_path)
    df = pd.read_csv(df_path)
    # Encode query
    query_embedding = embedding_model.encode([query_text])

    # Perform FAISS search
    distances, candidate_indices = index.search(np.array(query_embedding), top_k_each)
    if (dataset_name == 'gdelt') or (dataset_name == 'reliefweb'):
        # Only relevant themes
        valid_indices = df[df[themes].eq(1).any(axis=1)].index
    elif dataset_name == 'worldbank':
        # Only last index
        valid_indices = [df.index[-1]]
    else:
        # ACLED - keep all
        valid_indices = df.index
    indices = []
    indices_distance = []
    for idx, cand in enumerate(candidate_indices[0]):
        if cand in valid_indices:
            indices.append(cand)
            indices_distance.append(distances[0, idx])
    
    # Retrieve matching text
    retrieved_texts = df.iloc[candidate_indices[0]]['text'].tolist()
    # Retrieve matching source url
    if dataset_name == 'gdelt':
        retrieved_sources = df.iloc[candidate_indices[0]]['sourceurl'].tolist()
    elif dataset_name == 'reliefweb':
        retrieved_sources = df.iloc[candidate_indices[0]]['report_source_url'].tolist()
    else:
        retrieved_sources = [dataset_name] * len(indices_distance)
    
    return retrieved_texts, indices_distance, retrieved_sources

# COMMAND ----------

def retrieve_from_all_sources(query_text, themes, top_k_each=5):
    
    results = {}
    for dataset in embed_paths.keys():
        if 'worldbank' in dataset and 'Economy' not in themes:
            continue
        if 'acled' in dataset and 'Peace and Security' not in themes:
            continue
        try:
            retrieved_texts = search_dataset(dataset, query_text, themes, top_k_each)
            results[dataset] = retrieved_texts
            print(f'Processed {dataset}')
        except Exception as e:
            print(f"Error processing {dataset}: {e}")

    return results

# COMMAND ----------

def reorder_articles(articles, max_article):
    """Reorder articles from a list of indices."""

    # collect all together
    total_art, total_dst, sources, datasets = [], [], [], []
    for dataset, art_dist in articles.items():
        article, distances, source = art_dist
        total_art.extend(article)
        total_dst.extend(distances)
        sources.extend(source)
        one_dataset = [dataset] * len(article)
        datasets.extend(one_dataset)

    # sort by distance
    sorted_articles = sorted(list(zip(total_art, total_dst, sources, datasets)), key=lambda x: x[1])
    max_article = -1 * max_article
    sorted_articles = sorted_articles[max_article: ]

    # separate
    final_articles, final_distances, final_sources, final_datasets = [], [], [], []
    for article, distance, source, dataset in sorted_articles:
        final_articles.append(article)
        final_distances.append(distance)
        final_sources.append(source)
        final_datasets.append(dataset)
    
    # make into dataframe
    return_df = pd.DataFrame({'text': final_articles, 'distances': final_distances, 'source': final_sources, 'dataset': final_datasets})
    return_df['country'] = COUNTRY

    return return_df

# COMMAND ----------

query_dct = {
    'Politics and Goverance': f'The most relevant politics and governance trends in {COUNTRY}',
    'Peace and Security': f'The most severe peace and security events in {COUNTRY}',
    'Social Issues': f'The most pressing social issues in {COUNTRY}',
    'Economy': f'The most relevant economic trends in {COUNTRY}',
    'Food Security': f'The most relevant food security and agriculture trends in {COUNTRY}',
    'Public Health': f'The most relevant public health trends in {COUNTRY}',
    'Climate and Environment': f'The most relevant climate and environment trends in {COUNTRY}',
    'Humanitarian Operations': f'The most pressing humanitarian operations in {COUNTRY}'
}

df_all = pd.DataFrame()

for theme, query in query_dct.items():
    print(f'Processing {theme} +++++++++++++++++++++++')
    themes = [theme]
    # Retrieve the top 5 relevant documents from each dataset
    results = retrieve_from_all_sources(query, themes, top_k_each=5)
    # Retrieve most relevant 10 articles
    result_df = reorder_articles(results, max_article=10)
    result_df['theme'] = theme 
    df_all = pd.concat([df_all, result_df])
    print('')
    

# COMMAND ----------

# save
df_all.to_csv(f'/Volumes/{CATALOG}/{SCHEMA_OUT2}/{VOLUME_OUT2}/queried_{COUNTRY}_{EVENT_DATE_START}_{EVENT_DATE_END}.csv', index=False)

# COMMAND ----------

display(df_all)

# COMMAND ----------

for theme in set(df_all['theme']):
    print(f"\nTop results from {theme}:")
    sub = df_all[df_all['theme'] == theme]
    texts = sub['text'].tolist()
    for text in texts:
        print("--->", text[:400])  # Print first 200 characters of each result
        print("_"*14)
    print("*"*28)

# COMMAND ----------

 