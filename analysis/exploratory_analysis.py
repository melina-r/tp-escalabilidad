# análisis del dataset
"""

<class 'pandas.core.frame.DataFrame'>
Index: 250000 entries, 0 to 24999
Data columns (total 6 columns):
 #   Column         Non-Null Count   Dtype
---  ------         --------------   -----
 0   abstract       248157 non-null  object
 1   date_created   522 non-null     datetime64[ms]
 2   date_modified  250000 non-null  datetime64[ms]
 3   in_language    250000 non-null  object
 4   name           250000 non-null  object
 5   url            250000 non-null  object
dtypes: datetime64[ms](2), object(4)
memory usage: 13.4+ MB

solo 522 con fecha de creacion, probablemente tengamos que usar el date_modified
para el 5
"""
