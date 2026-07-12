"""Realistic product catalog: 500 products across 7 categories."""

import random

CATEGORIES = {
    "Electronics": {
        "products": [
            "Smartphone X", "Laptop Pro", "Wireless Earbuds", "USB-C Hub",
            "Portable Charger", "Bluetooth Speaker", "Smart Watch",
            "Tablet", "Mechanical Keyboard", "Gaming Mouse",
            "4K Monitor", "Webcam HD", "External SSD", "Wi-Fi Router",
            "Drone", "Fitness Tracker", "E-Reader", "Digital Camera",
            "VR Headset", "Smart Thermostat", "Noise Cancelling Headphones",
            "Action Camera", "Power Strip", "Cable Kit",
        ],
        "price_range": (15, 2000),
    },
    "Clothing": {
        "products": [
            "Classic T-Shirt", "Slim Fit Jeans", "Winter Jacket",
            "Running Shoes", "Cotton Sweater", "Denim Jacket",
            "Casual Shorts", "Formal Shirt", "Leather Belt",
            "Wool Scarf", "Sports Bra", "Yoga Pants",
            "Polo Shirt", "Cardigan", "Rain Coat",
            "Hiking Boots", "Sandals", "Dress Shoes",
            "Baseball Cap", "Winter Gloves", "Swim Trunks",
            "Sun Hat", "Running Shorts", "Compression Socks",
        ],
        "price_range": (10, 250),
    },
    "Home & Kitchen": {
        "products": [
            "Coffee Maker", "Non-Stick Pan Set", "Bed Sheet Set",
            "Throw Pillow", "Kitchen Knife Set", "LED Desk Lamp",
            "Vacuum Cleaner", "Blender", "Toaster",
            "Bath Towel Set", "Cutting Board", "Food Storage Set",
            "Air Purifier", "Smart Light Bulb", "Electric Kettle",
            "Slow Cooker", "Wine Glasses Set", "Picture Frame",
            "Scented Candle", "Wall Clock", "Ironing Board",
            "Dish Rack", "Placemat Set", "Measuring Cups",
        ],
        "price_range": (8, 400),
    },
    "Books": {
        "products": [
            "The Great Adventure", "Data Engineering 101", "Python Cookbook",
            "SQL Mastery", "Machine Learning Basics", "The Art of Code",
            "History of Computing", "Design Patterns", "Clean Architecture",
            "System Design Interview", "The Pragmatic Programmer",
            "Deep Learning", "Cloud Architecture", "DevOps Handbook",
            "Algorithms Unlocked", "Statistics for Data Science",
            "Storytelling with Data", "The Lean Startup", "Hooked",
            "Atomic Habits", "Thinking Fast and Slow", "Sapiens",
            "The Alchemist", "Dune",
        ],
        "price_range": (10, 60),
    },
    "Sports & Outdoors": {
        "products": [
            "Yoga Mat", "Dumbbell Set", "Resistance Bands",
            "Water Bottle", "Camping Tent", "Sleeping Bag",
            "Hiking Backpack", "Jump Rope", "Foam Roller",
            "Cycling Helmet", "Tennis Racket", "Soccer Ball",
            "Basketball", "Fishing Rod", "Cooler Bag",
            "Binoculars", "Compass", "Headlamp",
            "Portable Hammock", "Cutting Board Set",
        ],
        "price_range": (5, 300),
    },
    "Beauty": {
        "products": [
            "Moisturizer", "Face Serum", "Lip Balm Set",
            "Shampoo", "Conditioner", "Hair Dryer",
            "Makeup Brush Set", "Nail Polish Kit", "Perfume",
            "Sunscreen SPF50", "Eye Cream", "Face Mask Set",
            "Body Lotion", "Hand Cream", "Essential Oil Set",
            "Hair Straightener", "Electric Razor", "Tweezers Set",
        ],
        "price_range": (5, 120),
    },
    "Food & Grocery": {
        "products": [
            "Organic Coffee Beans", "Green Tea Collection", "Dark Chocolate Box",
            "Mixed Nuts Pack", "Protein Bars", "Olive Oil",
            "Spice Set", "Honey Jar", "Granola Pack",
            "Pasta Variety Pack", "Hot Sauce Set", "Trail Mix",
            "Matcha Powder", "Coconut Water Pack", "Almond Butter",
        ],
        "price_range": (3, 50),
    },
}


def build_catalog():
    products = []
    product_id = 1
    for category, data in CATEGORIES.items():
        for name in data["products"]:
            min_p, max_p = data["price_range"]
            price = round(random.uniform(min_p, max_p) * 1.5, 2)
            products.append({
                "product_id": product_id,
                "name": name,
                "category": category,
                "price": max(price, 0.99),
            })
            product_id += 1
    return products


CATALOG = build_catalog()


def get_product(product_id):
    for p in CATALOG:
        if p["product_id"] == product_id:
            return p
    return CATALOG[0]


def random_product():
    return random.choice(CATALOG)


def product_for_category(category):
    matching = [p for p in CATALOG if p["category"] == category]
    return random.choice(matching) if matching else random_product()


def total_products():
    return len(CATALOG)
