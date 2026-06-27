# Big Data Sales Forecasting with Hadoop HDFS and Spark MLlib

Project ini merupakan implementasi teknologi Big Data untuk melakukan peramalan penjualan bulanan menggunakan dataset Iowa Liquor Sales. Data transaksi berukuran besar disimpan pada Hadoop Distributed File System (HDFS), kemudian diproses menggunakan Apache Spark. Model machine learning dibangun menggunakan Spark MLlib untuk memprediksi total penjualan bulan berikutnya.

## Tools
- Hadoop HDFS
- YARN
- Apache Spark
- Spark MLlib
- Python
- Jupyter Notebook
- VS Code WSL

## Dataset
Dataset yang digunakan adalah Iowa Liquor Sales. Dataset mentah tidak disertakan dalam repository karena berukuran besar. Data yang disertakan adalah hasil agregasi bulanan.

## Workflow
1. Upload dataset mentah ke HDFS
2. Preprocessing dan agregasi data transaksi menjadi data bulanan
3. Feature engineering
4. Training model Spark MLlib
5. Evaluasi model menggunakan RMSE, MAE, MAPE, sMAPE, dan R2 Score
6. Forecast penjualan 6 bulan ke depan
7. Simpan hasil model dan output ke HDFS

## Models
- Linear Regression
- Random Forest Regressor

## Output
- Model evaluation result
- Prediction result
- Best model selection
- Future forecast result
- Visualization figures

