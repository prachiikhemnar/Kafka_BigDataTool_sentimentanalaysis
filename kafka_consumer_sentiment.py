from kafka import KafkaConsumer
from nltk.sentiment.vader import SentimentIntensityAnalyzer
import nltk
import json
import pandas as pd
import re
import time

# Download VADER lexicon
nltk.download('vader_lexicon')

# Kafka Consumer
consumer = KafkaConsumer(
    'tweets',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest'
)

sid = SentimentIntensityAnalyzer()
tweets_list = []

print("🔥 Kafka Consumer Started with VADER...")

for message in consumer:
    tweet = message.value
    text = tweet.get('text', '')

    if not text:
        continue

    # VADER sentiment
    scores = sid.polarity_scores(text)
    compound = scores['compound']
    if compound >= 0.05:
        label = "Positive"
    elif compound <= -0.05:
        label = "Negative"
    else:
        label = "Neutral"

    # Store tweet and label in memory
    tweets_list.append({'text': text, 'label': label})

    # Create DataFrame
    df = pd.DataFrame(tweets_list)

    # Sentiment percentages
    percentages = df['label'].value_counts(normalize=True) * 100

    # Top trending hashtags
    hashtags = df['text'].dropna().apply(lambda x: re.findall(r"#(\w+)", x))
    all_hashtags = [tag.lower() for sublist in hashtags for tag in sublist]
    top_hashtags = pd.Series(all_hashtags).value_counts().head(5)

    # Clear console and display live stats
    print("\033[H\033[J")  # clear screen
    print("📊 Live Sentiment Analysis")
    print(percentages)
    
    time.sleep(10)
