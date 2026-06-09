import urllib.request
import os

books = {
    "shakespeare.txt": "https://www.gutenberg.org/cache/epub/100/pg100.txt",
    "pride_prejudice.txt": "https://www.gutenberg.org/cache/epub/1342/pg1342.txt",
    "alice_wonderland.txt": "https://www.gutenberg.org/cache/epub/11/pg11.txt",
    "sherlock_holmes.txt": "https://www.gutenberg.org/cache/epub/1661/pg1661.txt",
    "frankenstein.txt": "https://www.gutenberg.org/cache/epub/84/pg84.txt",
}

os.makedirs(".", exist_ok=True)

for filename, url in books.items():
    print(f"Đang tải {filename}...")
    urllib.request.urlretrieve(url, filename)
    print(f"✅ Xong: {filename}")

print("\n✅ Tải xong tất cả dataset!")