# Image de base officielle du cours, identique pour Master et Worker (mêmes versions partout)
FROM apache/spark:3.5.0
USER root
# numpy : requis par MLlib ; pandas/pyarrow : échanges vectorisés (Pandas UDF, cf. cours 3.8)
RUN pip install --no-cache-dir numpy pandas pyarrow
USER 1001
