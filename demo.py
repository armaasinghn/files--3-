"""
X-Ray Demo: Competitor Matching Pipeline

This demo simulates the Amazon competitor discovery scenario:
1. A GOOD run that correctly matches a phone charger to another phone charger
2. A BAD run where a phone case incorrectly matches to a laptop stand
3. Queries showing how to find and debug the bad run

Run:
    1. Start the API:  uvicorn api:app --port 8000
    2. Run this demo:  python demo.py
"""

import random
import time
from typing import Optional
from dataclasses import dataclass

from xray import XRay

# ============================================================================
# Simulated Data & Services
# ============================================================================

@dataclass
class Product:
    asin: str
    title: str
    category: str
    price: float
    rating: float
    reviews: int

    def to_dict(self):
        return {
            "asin": self.asin,
            "title": self.title,
            "category": self.category,
            "price": self.price,
            "rating": self.rating,
            "reviews": self.reviews
        }


# Simulated product catalog
CATALOG = [
    # Phone chargers
    Product("B07CHARGER1", "Anker 20W USB-C Fast Charger", "Cell Phone Accessories > Chargers", 19.99, 4.7, 45000),
    Product("B07CHARGER2", "Samsung 25W Super Fast Charger", "Cell Phone Accessories > Chargers", 24.99, 4.5, 32000),
    Product("B07CHARGER3", "Apple 20W USB-C Power Adapter", "Cell Phone Accessories > Chargers", 19.00, 4.8, 89000),
    
    # Phone cases
    Product("B08CASE1", "Spigen Ultra Hybrid iPhone Case", "Cell Phone Accessories > Cases", 15.99, 4.6, 67000),
    Product("B08CASE2", "OtterBox Defender Series Case", "Cell Phone Accessories > Cases", 49.99, 4.4, 23000),
    
    # Laptop stands (should NOT match phone products)
    Product("B09STAND1", "Rain Design mStand Laptop Stand", "Office Products > Laptop Stands", 49.99, 4.7, 12000),
    Product("B09STAND2", "Twelve South Curve Stand for MacBook", "Office Products > Laptop Stands", 59.99, 4.5, 8000),
    Product("B09STAND3", "SOUNDANCE Laptop Stand Aluminum", "Office Products > Laptop Stands", 25.99, 4.3, 15000),
    
    # Wireless chargers
    Product("B07WIRELESS1", "Anker Wireless Charger Pad", "Cell Phone Accessories > Chargers", 15.99, 4.4, 54000),
    Product("B07WIRELESS2", "Samsung Wireless Charger Fast Charge", "Cell Phone Accessories > Chargers", 29.99, 4.3, 28000),
    
    # Random other products
    Product("B10RANDOM1", "AmazonBasics USB Cable", "Electronics > Cables", 7.99, 4.2, 120000),
    Product("B10RANDOM2", "Logitech MX Master 3 Mouse", "Electronics > Mice", 99.99, 4.8, 45000),
]


class MockLLM:
    """Simulated LLM for keyword generation and ranking."""
    
    def __init__(self, should_fail: bool = False):
        self.should_fail = should_fail
        self.last_reasoning = ""
    
    def generate_keywords(self, product: Product) -> list[str]:
        """Generate search keywords from product."""
        if self.should_fail:
            # BAD: Focus on generic word "stand" instead of "phone"
            self.last_reasoning = (
                "Analyzing product title: 'Phone Stand Holder'.\n"
                "Extracted key nouns: 'Stand', 'Holder'.\n"
                "Generated keywords focusing on stand-related products."
            )
            return ["stand", "holder", "mount", "desk stand"]
        else:
            # GOOD: Focus on product type
            self.last_reasoning = (
                f"Analyzing product: '{product.title}'.\n"
                f"Category: {product.category}.\n"
                f"Generated keywords focusing on similar products in same category."
            )
            title_words = product.title.lower().split()
            return [w for w in title_words if len(w) > 3][:5] + [product.category.split(">")[-1].strip().lower()]
    
    def rank_candidates(self, candidates: list[Product], source: Product) -> list[dict]:
        """Rank candidates by relevance."""
        ranked = []
        for c in candidates:
            # Simple scoring
            score = random.uniform(0.5, 1.0)
            if c.category == source.category:
                score += 0.3
            if abs(c.price - source.price) < 10:
                score += 0.2
            
            ranked.append({
                "product": c.to_dict(),
                "score": round(min(score, 1.0), 3),
                "reasoning": f"Score {score:.2f}: Category match={c.category == source.category}, Price proximity={abs(c.price - source.price):.2f}"
            })
        
        ranked.sort(key=lambda x: -x["score"])
        
        self.last_reasoning = (
            f"Ranked {len(candidates)} candidates.\n"
            f"Top match: {ranked[0]['product']['title']} with score {ranked[0]['score']}.\n"
            f"Reasoning: {ranked[0]['reasoning']}"
        )
        
        return ranked


class MockCatalogSearch:
    """Simulated catalog search."""
    
    def search(self, keywords: list[str]) -> list[Product]:
        """Search catalog for products matching keywords."""
        results = []
        for product in CATALOG:
            title_lower = product.title.lower()
            category_lower = product.category.lower()
            
            for kw in keywords:
                if kw.lower() in title_lower or kw.lower() in category_lower:
                    results.append(product)
                    break
        
        return results


# ============================================================================
# The Pipeline
# ============================================================================

def find_competitor(
    product: Product,
    xray: XRay,
    llm: MockLLM,
    catalog: MockCatalogSearch,
    price_tolerance: float = 0.5,
    min_rating: float = 4.0,
    min_reviews: int = 1000
) -> Optional[Product]:
    """
    Find the best competitor product to benchmark against.
    
    Steps:
    1. Generate search keywords (LLM)
    2. Search catalog (API)
    3. Filter by price, rating, reviews (Filter)
    4. Rank by relevance (LLM)
    5. Select best match (Select)
    """
    
    with xray.run("competitor_match", input=product.to_dict(), tags=["demo"]) as run:
        
        # Step 1: Generate keywords
        with run.step("generate_keywords", type="llm") as step:
            keywords = llm.generate_keywords(product)
            step.input({"product_title": product.title, "category": product.category})
            step.output(keywords)
            step.reasoning(llm.last_reasoning)
        
        # Step 2: Search catalog
        with run.step("search_catalog", type="search") as step:
            candidates = catalog.search(keywords)
            step.input({"keywords": keywords})
            step.output([c.to_dict() for c in candidates])
            step.metric("keywords_used", len(keywords))
        
        if not candidates:
            run.output(None)
            run.fail("No candidates found")
            return None
        
        # Step 3: Filter candidates
        with run.step("filter_candidates", type="filter") as step:
            step.input([c.to_dict() for c in candidates])
            
            min_price = product.price * (1 - price_tolerance)
            max_price = product.price * (1 + price_tolerance)
            
            filtered = []
            rejected = []
            
            for c in candidates:
                # Don't match to self
                if c.asin == product.asin:
                    rejected.append({"item": c.to_dict(), "reason": "self_match"})
                    continue
                
                # Price filter
                if c.price < min_price or c.price > max_price:
                    rejected.append({"item": c.to_dict(), "reason": "price_out_of_range"})
                    continue
                
                # Rating filter
                if c.rating < min_rating:
                    rejected.append({"item": c.to_dict(), "reason": "low_rating"})
                    continue
                
                # Review count filter
                if c.reviews < min_reviews:
                    rejected.append({"item": c.to_dict(), "reason": "insufficient_reviews"})
                    continue
                
                filtered.append(c)
            
            step.output([c.to_dict() for c in filtered])
            step.rejected(rejected, group_by="reason")
            step.metrics({
                "price_range": f"${min_price:.2f}-${max_price:.2f}",
                "min_rating": min_rating,
                "min_reviews": min_reviews
            })
        
        if not filtered:
            run.output(None)
            run.fail("All candidates filtered out")
            return None
        
        # Step 4: Rank candidates
        with run.step("rank_candidates", type="llm") as step:
            step.input([c.to_dict() for c in filtered])
            ranked = llm.rank_candidates(filtered, product)
            step.output(ranked)
            step.reasoning(llm.last_reasoning)
        
        # Step 5: Select best match
        with run.step("select_best", type="select") as step:
            best = ranked[0]
            step.input({"candidates_count": len(ranked)})
            step.output(best)
            step.alternatives(ranked[1:5])  # Show runner-ups
            step.metric("confidence", best["score"])
            step.metric("margin", best["score"] - ranked[1]["score"] if len(ranked) > 1 else 1.0)
        
        # Record final output
        run.output(best)
        
        # Return the product
        return next(p for p in CATALOG if p.asin == best["product"]["asin"])


# ============================================================================
# Demo Runner
# ============================================================================

def run_demo():
    """Run the complete demo."""
    
    print("=" * 60)
    print("X-Ray SDK Demo: Competitor Matching Pipeline")
    print("=" * 60)
    
    # Initialize
    xray = XRay("http://localhost:8001", async_send=False)  # Sync for demo
    catalog = MockCatalogSearch()
    
    # -------------------------------------------------------------------------
    # SCENARIO 1: Good Run
    # -------------------------------------------------------------------------
    print("\n[SCENARIO 1] Good Run: Phone Charger → Phone Charger")
    print("-" * 60)
    
    source_product = Product(
        asin="B07MYSOURCE",
        title="UGREEN 20W USB-C Charger Fast Charging",
        category="Cell Phone Accessories > Chargers",
        price=18.99,
        rating=4.5,
        reviews=15000
    )
    
    good_llm = MockLLM(should_fail=False)
    result = find_competitor(source_product, xray, good_llm, catalog)
    
    if result:
        print(f"✓ Source:  {source_product.title}")
        print(f"✓ Match:   {result.title}")
        print(f"✓ Category match: {result.category == source_product.category}")
    
    time.sleep(0.5)  # Let async send complete
    
    # -------------------------------------------------------------------------
    # SCENARIO 2: Bad Run (Intentional Failure)
    # -------------------------------------------------------------------------
    print("\n[SCENARIO 2] Bad Run: Phone Stand → Laptop Stand (BUG!)")
    print("-" * 60)
    
    source_product = Product(
        asin="B08PHONESTAND",
        title="Phone Stand Holder for Desk",
        category="Cell Phone Accessories > Stands",
        price=12.99,
        rating=4.3,
        reviews=8000
    )
    
    bad_llm = MockLLM(should_fail=True)  # Will generate bad keywords
    result = find_competitor(source_product, xray, bad_llm, catalog)
    
    if result:
        print(f"✗ Source:  {source_product.title}")
        print(f"✗ Match:   {result.title}")
        print("✗ BUG: Matched to wrong category!")
        print(f"  Source category: {source_product.category}")
        print(f"  Match category:  {result.category}")
    
    time.sleep(0.5)
    
    # -------------------------------------------------------------------------
    # DEBUGGING QUERIES
    # -------------------------------------------------------------------------
    print("\n" + "=" * 60)
    print("DEBUGGING: How to find the bug")
    print("=" * 60)
    
    print("""
Now let's debug using X-Ray API queries:

1. Find all failed or suspicious runs:
   GET /runs?pipeline=competitor_match

2. Look at a specific run:
   GET /runs/{run_id}

3. Find steps with high drop rates:
   GET /steps?step_type=filter&min_drop_rate=0.9

4. Search for LLM reasoning issues:
   GET /steps?search=Stand

5. Get statistics:
   GET /stats

Try these queries:
   curl http://localhost:8001/runs?pipeline=competitor_match
   curl http://localhost:8001/steps?step_type=llm
   curl http://localhost:8001/stats
""")
    
    # -------------------------------------------------------------------------
    # API Query Demo
    # -------------------------------------------------------------------------
    print("\n" + "-" * 60)
    print("Running API queries to demonstrate debugging...")
    print("-" * 60)
    
    try:
        import httpx
        
        # List all runs
        print("\n[Query 1] GET /runs?pipeline=competitor_match")
        response = httpx.get("http://localhost:8001/runs?pipeline=competitor_match")
        data = response.json()
        print(f"Found {data['total']} runs:")
        for run in data['runs']:
            print(f"  - {run['run_id'][:8]}... | status={run['status']} | input={run['input'].get('title', 'N/A')[:30]}...")
        
        # Get first run details
        if data['runs']:
            run_id = data['runs'][0]['run_id']
            print(f"\n[Query 2] GET /runs/{run_id[:8]}...")
            response = httpx.get(f"http://localhost:8001/runs/{run_id}")
            run_detail = response.json()
            print(f"Run: {run_detail['pipeline']}")
            print(f"Status: {run_detail['status']}")
            print("Steps:")
            for step in run_detail['steps']:
                drop_info = f"drop={step['drop_rate']:.1%}" if step['drop_rate'] else ""
                print(f"  {step['sequence']}. {step['name']} ({step['step_type']}) {drop_info}")
                if step['reasoning']:
                    print(f"     Reasoning: {step['reasoning'][:80]}...")
        
        # Find LLM steps
        print("\n[Query 3] GET /steps?step_type=llm")
        response = httpx.get("http://localhost:8001/steps?step_type=llm")
        data = response.json()
        print(f"Found {data['total']} LLM steps")
        for step in data['steps'][:3]:
            print(f"  - {step['name']}: {(step['reasoning'] or '')[:60]}...")
        
        # Get stats
        print("\n[Query 4] GET /stats")
        response = httpx.get("http://localhost:8001/stats")
        stats = response.json()
        print(f"Runs by status: {stats['runs_by_status']}")
        print(f"Runs last hour: {stats['runs_last_hour']}")
        
    except ImportError:
        print("(Install httpx to see API query demo: pip install httpx)")
    except Exception as e:
        print(f"(API query failed - is the server running? Error: {e})")
    
    print("\n" + "=" * 60)
    print("Demo complete!")
    print("=" * 60)


if __name__ == "__main__":
    run_demo()
