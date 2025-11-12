import os
import re
import time
from django import db
from flask import Flask, jsonify, render_template, request, redirect, stream_with_context, Response
from kafka import KafkaProducer
import json
import pandas as pd
from pymongo import MongoClient
from bson.json_util import dumps
import urllib.parse
from dotenv import load_dotenv
load_dotenv()

os.environ['PYTHONIOENCODING'] = 'utf-8'

user = os.getenv("MONGO_USERNAME")
password = os.getenv("MONGO_PASSWORD")

app = Flask(__name__)
app.secret_key = 'TESTING' 

producer = KafkaProducer(bootstrap_servers = ['localhost:9092'], value_serializer=  lambda x: json.dumps(x).encode('utf-8'))

# MongoDB connection with URL-encoded credentials
username = urllib.parse.quote_plus(user)
password = urllib.parse.quote_plus(password)


# Test MongoDB connection
def test_connection():
    try:
        
        client = MongoClient(f"mongodb+srv://{username}:{password}@cluster0.93tupry.mongodb.net/Virtual_tellecaller?retryWrites=true&w=majority&appName=Cluster0")
        client.admin.command('ping')
        print("MongoDB connection successful!")
        return True
    except Exception as e:
        print(f"MongoDB connection failed: {e}")
        return False

def watch_changes():
    try:
        client = MongoClient(f"mongodb+srv://{username}:{password}@cluster0.93tupry.mongodb.net/Virtual_tellecaller?retryWrites=true&w=majority&appName=Cluster0")
        db = client["BDS-Assignment"]
        collection = db["bds-assignment"]

        
        # Test if collection exists and has documents
        doc_count = collection.count_documents({})
        print(f"Collection has {doc_count} documents")
        
        change_stream = collection.watch([{'$match': {'operationType': 'insert'}}])
        for change in change_stream:
            yield 'data: {}\n\n'.format(dumps(change['fullDocument']))
    except Exception as e:
        print(f"Error in watch_changes: {e}")
        yield f'data: {{"error": "Connection failed: {str(e)}"}}\n\n'

def map_prediction_to_sentiment(prediction):
    sentiments = {
        0: 'Negative',
        1: 'Positive',
        2: 'Neutral',
        3: 'Irrelevant'
    }
    return sentiments.get(prediction, 'Unknown')

@app.route('/test_db')
def test_db():
    if test_connection():
        return jsonify({"status": "success", "message": "MongoDB connection working"})
    else:
        return jsonify({"status": "error", "message": "MongoDB connection failed"})

@app.route('/stream_inserts')
def stream_inserts():
    def generate():
        try:
            for change in watch_changes():
                if "error" in change:
                    yield change
                else:
                    data = json.loads(change.strip("data:"))
                    if "error" not in data:
                        data["prediction"] = map_prediction_to_sentiment(data["prediction"])
                    yield 'data: {}\n\n'.format(json.dumps(data))
        except Exception as e:
            yield f'data: {{"error": "Stream error: {str(e)}"}}\n\n'
    return Response(generate(), mimetype='text/event-stream')

@app.route("/", methods = ['GET'])
def index():
    return render_template('index.html')

@app.route("/stream", methods=['GET'])
def test():
    return render_template('streaming.html')

@app.route("/validation", methods=['GET'])
def validation():
    username = urllib.parse.quote_plus("bhaumilpanchal")
    password = urllib.parse.quote_plus("shadow@123")
    client = MongoClient(f"mongodb+srv://{username}:{password}@cluster0.93tupry.mongodb.net/Virtual_tellecaller?retryWrites=true&w=majority&appName=Cluster0")
    db = client["BDS-Assignment"]
    collection = db["bds-assignment"]
    predictions = list(collection.find({}, {"_id": 0, "TweetID": 1, "Content": 1, "prediction": 1, "confidence": 1}))
    return render_template('validation.html', predictions=predictions)

@app.route('/produce_tweets', methods = ['POST'])
def clear_tweets():
    data = request.json
    tweet_content = data['tweetContent']
    pattern = re.compile(r'[^\w\s.,!?;:\-\'"&()]')
    tweet_content = pattern.sub('', tweet_content)
    print("Received tweet content:", tweet_content)
    producer.send('tweets', value = tweet_content)
    return jsonify({"tweetContent": tweet_content})

@app.route('/stream_csv', methods=['GET'])
def stream_csv():
    def generate():

       
        data = pd.read_csv('.././Spark/twitter_validation.csv', encoding='utf-8')
        for index, row in data.iterrows():
            json_data = json.dumps({"content": row[3]})
            yield f"{json_data}\n"
            time.sleep(5)  
            
    return Response(stream_with_context(generate()), mimetype='application/json')

if __name__ == "__main__":
    app.run()