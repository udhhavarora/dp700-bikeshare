#!/usr/bin/env python
# coding: utf-8

# ## Notebook 1
# 
# New notebook

# In[4]:


import requests

r = requests.get(
    "https://archive-api.open-meteo.com/v1/archive",
    params={
        "latitude": 40.71,
        "longitude": -74.01,
        "start_date": "2025-02-01",
        "end_date": "2025-02-28",
        "hourly": "temperature_2m,precipitation",
        "timezone": "America/New_York",
    },
)
print(r.status_code)
print(r.json()["hourly"].keys())


# In[ ]:


import pandas as pd
from pyspark.sql import functions as F

pdf = pd.DataFrame(r.json()["hourly"])
df = (
    spark.createDataFrame(pdf)
    .withColumn("ingested_at", F.current_timestamp())
    .withColumn("source", F.lit("open-meteo-archive"))
)
print(df.count())
df.show(5)


# In[ ]:


df.write.format("delta").mode("overwrite").saveAsTable("bronze_weather")
spark.sql("SELECT COUNT(*) AS n FROM bronze_weather").show()


# In[ ]:


spark.sql("SELECT COUNT(*) AS trips FROM bronze_trips").show()


# In[ ]:




