from kafka import KafkaConsumer   # Kafka consumer library
import json
from pyspark.sql import SparkSession  # Spark session
from pyspark.ml.classification import LogisticRegressionModel  # For loading the trained model
from pyspark.ml.feature import IDFModel, Tokenizer, StopWordsRemover, HashingTF  # Feature transformers
from pyspark.sql.functions import udf, col  # For UDFs and column operations
from pyspark.sql.types import StringType, FloatType, StructType, StructField # Data types
from pyspark.ml.linalg import SparseVector, DenseVector # For handling vectors
from pymongo import MongoClient 
import urllib.parse # For URL encoding
import os 
from dotenv import load_dotenv
load_dotenv()

user = os.getenv("MONGO_USERNAME")
password = os.getenv("MONGO_PASSWORD")

# UDF to get max probability from vector
def max_prob_vector(v):
    if isinstance(v, SparseVector) or isinstance(v, DenseVector):
        return float(max(v.toArray()))
    return 0.0



#Setting up Spark session
spark = SparkSession.builder \
    .appName("RealTimeTweetProcessing") \
    .master("local[*]") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Register UDF
get_max_prob = udf(max_prob_vector, FloatType())

# Load models
model = LogisticRegressionModel.load("LogisticRegression_Model_V1/bestModel")
idfModel = IDFModel.load("IDF_V1")  

# Define schema
schema = StructType([StructField("content", StringType(), True)])

# MongoDB connection with URL-encoded credentials



username = urllib.parse.quote_plus(user)
password = urllib.parse.quote_plus(password)

client = MongoClient(f"mongodb+srv://{username}:{password}@cluster0.93tupry.mongodb.net/Virtual_tellecaller?retryWrites=true&w=majority&appName=Cluster0")
db = client["BDS-Assignment"]
collection = db["bds-assignment"]

# Kafka consumer connect to 'tweets' topic 
consumer = KafkaConsumer(
    'tweets',   # Topic name
    bootstrap_servers=['kafka:29092'],  # Kafka server address
    enable_auto_commit=False, 
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),  # Deserialize JSON messages from bytes to dict
)

# Transformers
tokenizer = Tokenizer(inputCol="content", outputCol="words")   # Tokenize the tweet content into words
remover = StopWordsRemover(inputCol="words", outputCol="filtered") # Remove stop words like "the", "is", etc.
hashingTF = HashingTF(inputCol="filtered", outputCol="rawFeatures") # Convert words to term frequency vectors

print("Starting Kafka consumer...")

for message in consumer:  # Continuously listen for messages
    try:
        tweet_content = message.value
        if tweet_content:
            print(f"Received tweet: {tweet_content}")
            df = spark.createDataFrame([(tweet_content,)], schema=schema)  # Create Spark DataFrame from tweet content 
            
            # Transform and predict (Transform raw text to features and predict sentiment)
            words_df = tokenizer.transform(df) # Tokenization
            filtered_df = remover.transform(words_df) # Stop words removal
            features_df = hashingTF.transform(filtered_df) # Term frequency vectorization
            rescaled_data = idfModel.transform(features_df) # Apply IDF transformation
            predictions = model.transform(rescaled_data) # Predict sentiment
            
            # Extract confidence score from probability vector
            predictions_with_confidence = predictions.withColumn(
                "confidence",
                get_max_prob(col("probability"))
            )


            
            # Save to MongoDB
            predictions_to_save = predictions_with_confidence.select("content", "prediction", "confidence").collect()
            for row in predictions_to_save:
                record = {
                    "content": row["content"], 
                    "prediction": int(row["prediction"]), 
                    "confidence": float(row["confidence"]) if row["confidence"] is not None else 0.0
                }
                print(f"Tweet: {row['content']}, Prediction: {row['prediction']}, Confidence: {row['confidence']}")
                collection.insert_one(record)

    except Exception as e:
        print(f"Error processing message: {e}")
        import traceback
        traceback.print_exc()

spark.stop()
print("Kafka consumer closed.")
