import requests
from datetime import datetime, timedelta
from langgraph.graph import StateGraph, START, END
from typing_extensions import TypedDict

import cloudinary
from cloudinary import CloudinaryImage
import cloudinary.uploader
import cloudinary.api

import asyncio
from typing import Callable, Any
import time

from dotenv import load_dotenv
import os

load_dotenv()

cloud_name = os.getenv("CLOUDINARY_CLOUD_NAME")
api_key = os.getenv("CLOUDINARY_API_KEY")
api_secret = os.getenv("CLOUDINARY_API_SECRET")

ai_worker_api_url = os.getenv("AI_WORKER_API_URL", "http://localhost:8787")

cloudinary.config(
    cloud_name = cloud_name,
    api_key = api_key,
    api_secret = api_secret
)

class NewsState(TypedDict):
    headlines: list[str]
    summary: str
    image_url: str
    access_token: str
    ai_summary: str

graph_builder = StateGraph(NewsState)

def fetch_news():
    today = datetime.now()
    yesterday = today - timedelta(days=1)
    response = requests.get("https://newsapi.org/v2/everything", params={
        "apiKey": os.getenv("NEWS_API_KEY"),
        "q": "technology",
        "language": "en",
        "sortBy": "publishedAt",
        "from" : yesterday.strftime("%Y-%m-%d"),
    })
    return response.json()

def process_news(data):
    articles = data.get("articles", [])
    headlines = [article["title"] for article in articles]
    return headlines[:10]  # Return top 10 headlines

def summarize_headlines(headlines):
    summary = f"Total Articles: {len(headlines)}\n"
    summary += "\n".join(f"- {headline}" for headline in headlines)
    
    return summary

# def upload_to_cloudinary(image_path):

def get_data_from_state(state: NewsState):
    headlines = process_news(fetch_news())
    summary = summarize_headlines(headlines=headlines)
    
    return {
        "headlines": headlines,
        "summary": summary
    }
    

def write_with_ai(state: NewsState):
    # Placeholder for AI summarization logic
    
    response = requests.post(
        f"{ai_worker_api_url}/format-text",
        json={"text": state['summary'], "imageUrl": state['image_url']}
    )
    print("AI Response:", response.json())
    ai_summary = response.json().get("result", "").get("output", [])[1].get("content", [])[0].get("text", "")
    return {"ai_summary": ai_summary}

def generate_image_with_ai(state: NewsState):
    prompt = f"Create an image representing the following news summary:\n{state['headlines'][0]}"
    
    response = requests.post(
        f"{ai_worker_api_url}/generate-image-phoenix",
        json={"prompt": prompt}
    )
    
    with open ("generated_image.png", "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)
            
    image_url = upload_to_cloudinary()
    return {"image_url": image_url}
            

def upload_to_cloudinary():
    upload_result = cloudinary.uploader.upload("generated_image.png", folder="blogger-news-bot/")
    return upload_result.get("secure_url", "")

def generate_access_token(state: NewsState):
    refresh_token = os.getenv("REFRESH_TOKEN")
    client_id = os.getenv("CLIENT_ID")
    client_secret = os.getenv("CLIENT_SECRET")
    
    response = requests.post(
        "https://oauth2.googleapis.com/token",
        data={
            "client_id": client_id,
            "client_secret": client_secret,
            "refresh_token": refresh_token,
            "redirect_uri": "http://localhost",
            "grant_type": "refresh_token"
        }
    )
    
    access_token = response.json().get("access_token", "")
    return {"access_token": access_token}

def publish_to_blogger(state: NewsState):
    blogid = os.getenv("BLOG_ID")
    headers = {
        "Authorization": f"Bearer {state['access_token']}",
        "Content-Type": "application/json"
    }
    
    print("Publishing to Blogger", state["ai_summary"])
    response = requests.post(
        f"https://www.googleapis.com/blogger/v3/blogs/{blogid}/posts/",
        headers=headers,
        json={
            "kind": "blogger#post",
            "title": f"Tech News Update - {datetime.now().strftime('%Y-%m-%d')}",
            "content": state["ai_summary"]
        }
    )
    print("Blogger Post Response:", response.json())
    return response.json()

def error_handler(state: NewsState, error: Exception):
    print(f"Error occurred: {error}")
    return state

def retry_node(node_func: Callable[[NewsState], dict], retries: int = 3, delay: float = 1.0):
    def wrapped(state: NewsState):
        last_exc = None
        for attempt in range(1, retries + 1):
            try:
                return node_func(state)
            except Exception as e:
                print(f"[retry_node] {node_func.__name__} failed (attempt {attempt}/{retries}): {e}")
                last_exc = e
                if attempt < retries:
                    time.sleep(delay)
        # After exhausting retries, re-raise so graph-level error handler can run
        raise last_exc
    return wrapped

graph_builder.add_node("Fetch and Process News", get_data_from_state)
graph_builder.add_node("Generate Image with AI", retry_node(generate_image_with_ai, retries=3, delay=2.0))
graph_builder.add_node("Summarize with AI", retry_node(write_with_ai, retries=3, delay=2.0))
graph_builder.add_node("Generate Access Token", retry_node(generate_access_token, retries=3, delay=2.0))
graph_builder.add_node("Publish to Blogger", retry_node(publish_to_blogger, retries=3, delay=2.0))

graph_builder.add_edge(START, "Fetch and Process News")
graph_builder.add_edge("Fetch and Process News", "Generate Image with AI")
graph_builder.add_edge("Generate Image with AI", "Summarize with AI")
graph_builder.add_edge("Summarize with AI", "Generate Access Token")
graph_builder.add_edge("Generate Access Token", "Publish to Blogger")
graph_builder.add_edge("Publish to Blogger", END)



if __name__ == "__main__":
    graph = graph_builder.compile()
    # display(Image(graph.get_graph().draw_mermaid_png()))
    # png_bytes = graph.get_graph().draw_mermaid_png()
    # out_path = "graph.png"
    # with open(out_path, "wb") as f:
    #     f.write(png_bytes)
    initial_state: NewsState = {
        "headlines": [],
        "summary": "",
        "ai_summary": "",
        "image_url": "",
        "access_token": ""
    }
    graph.invoke(initial_state)
    # For testing individual functions
    # print(upload_to_cloudinary())
    

# print(summarize_headlines(process_news(fetch_news())))