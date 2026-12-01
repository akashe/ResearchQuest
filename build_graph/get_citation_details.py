import os
import random

import requests
import pandas as pd
from tqdm import tqdm
import time
import json

# Semantic Scholar Graph API base url
SEMANTIC_SCHOLAR_API_URL = "https://api.semanticscholar.org/graph/v1"

# Define the fields to be retrieved
fields = "url,title,year,authors,citationCount,abstract"
# Fields requested for each *referenced* paper (nested under "citedPaper" in the response)
reference_fields = "paperId,title,contexts,year,citationCount,abstract"

def append_to_json(new_ids, filepath):
    """Append new IDs to existing JSON file"""
    existing_ids = []
    if os.path.exists(filepath):
        with open(filepath, 'r') as f:
            existing_ids = json.load(f)
    
    # Convert to sets to remove duplicates
    all_ids = list(set(existing_ids + new_ids))
    with open(filepath, 'w') as f:
        json.dump(all_ids, f)

def append_to_csv(df, filepath):
    """Append dataframe to existing CSV without writing headers"""
    if os.path.exists(filepath):
        df.to_csv(filepath, mode='a', header=False, index=False)
    else:
        df.to_csv(filepath, index=False)

def save_references_to_jsonl(references, filename="data/references_complete.jsonl"):
    # One line per (paper, referenced paper) pair:
    # {"citingPaperId": <paper we fetched>, "citedPaper": {<referenced paper>}, "contexts": [...]}
    with open(filename, 'a') as f:
        for reference in references:
            if len(reference) != 0:
                f.write(json.dumps(reference) + '\n')


def load_processed_paper_ids(filename="data/references_complete.jsonl"):
    if not os.path.exists(filename):
        return set()

    processed_paper_ids = set()
    with open(filename, 'r') as f:
        for line in f:
            reference = json.loads(line)
            processed_paper_id = reference['citingPaperId']
            if processed_paper_id not in processed_paper_ids:
                processed_paper_ids.add(processed_paper_id)

    return processed_paper_ids


def keep_track_of_papers_with_more_than_10k_references(paper_id):
    # (file name kept from earlier runs so existing logs keep accumulating)
    if os.path.exists("data/papers_with_more_than_10k_citations.json"):
        with open("data/papers_with_more_than_10k_citations.json", "r") as f:
            papers_with_10k_plus_refs = json.load(f)
    else:
        papers_with_10k_plus_refs = []    
    papers_with_10k_plus_refs.append(paper_id)
    with open("data/papers_with_more_than_10k_citations.json", "w") as f:
        json.dump(papers_with_10k_plus_refs, f)

# Fetch the reference list (papers this paper cites) of one paper, paginated
def fetch_references(paper_id, fields, max_retries=8):
    references = []
    offset = 0
    limit = 1000
    while True:
        url = f"{SEMANTIC_SCHOLAR_API_URL}/paper/{paper_id}/references?offset={offset}&limit={limit}&fields={fields}"

        success = False
        backoff_base = 2

        for attempt in range(max_retries):
            try:
                response = requests.get(url, 
                                        # headers={'x-api-key': SEMANTIC_SCHOLAR_API_KEY}
                                        ).json()

                if 'message' in response or 'error' in response:
                    raise Exception
                
                if response is None or 'data' not in response:
                    return -1

                references.extend(response['data'])
                next_offset = response.get('next', None)
                success = True
                break
            except Exception as e:
                print(f"Error fetching references for paper {paper_id} (attempt {attempt + 1}): {e}")
                # print(response)
                # time.sleep(WAIT_FOR_FAILED_REQUEST + random.random())
                wait_time = backoff_base ** attempt
                time.sleep(wait_time)

        # time.sleep(1)

        if success:
            if not next_offset:
                break
            offset = next_offset
            if offset == 9000:
                # Semantic Scholar pages stop at offset+limit <= 9999, so have to adjust limit for the final request
                limit = 999
        else:
            if (offset == 9000 and limit == 999) or len(references) == 9999:
                print(f'Paper with more than 10k references {paper_id}')
                keep_track_of_papers_with_more_than_10k_references(paper_id)
                return references
            print(f"Failed to fetch references for paper {paper_id} after {max_retries} attempts. total queries till now"
                  f" {len(references)/1000}")
            return -1

    return references


def main():

    arxiv_paper_details = pd.read_csv("data/arxiv_papers_with_semantic_scholar_ids.csv")

    # Since we will be working with references instead of citations, we will not filter out papers with no citations
    # arxiv_papers_with_citations = arxiv_paper_details[arxiv_paper_details['citationCount'] > 0]
    semantic_paper_ids = arxiv_paper_details['paperId'].tolist()
    print(f'Total papers in data {len(semantic_paper_ids)}')

    # random.shuffle(semantic_paper_ids)

    # Papers whose references were already fetched
    processed_paper_ids= load_processed_paper_ids()
    print(f'Papers processed till now {len(processed_paper_ids)}')
    
    failed_paper_ids = []
    references_data = []

    # Papers with an empty reference list
    papers_with_no_references = []
    if os.path.exists('data/semantic_ids_with_no_references.json'): 
        with open("data/semantic_ids_with_no_references.json", "r") as f:
            papers_with_no_references = json.load(f)

    print(f'Papers with no reference {len(papers_with_no_references)}')


    processed_paper_ids = list(processed_paper_ids)
    # processed_paper_ids.extend(papers_with_no_references)


    all_papers = [paper_id for paper_id in semantic_paper_ids if paper_id not in processed_paper_ids]
    random.shuffle(all_papers)
    for paper in tqdm(all_papers, desc="Fetching references"):
        try:
            paper_id = paper
            references = fetch_references(paper_id, reference_fields)
            if references == -1:
                failed_paper_ids.append(paper_id)
                continue
            for reference in references:
                reference['citingPaperId'] = paper_id  # the paper whose reference list this is
                references_data.append(reference)
            save_references_to_jsonl(references)
            if len(references) == 0:
                papers_with_no_references.append(paper)
                # shortcut, remove this later
                with open("data/semantic_ids_with_no_references.json", "w") as f:
                    json.dump(papers_with_no_references, f)
                print(f'No references for {paper}')
        except Exception as e:
                print(f"Error processing paper {paper}: {e}")
                failed_paper_ids.append(paper)

    # Save all references to a CSV file
    if len(references_data) > 0:
        references_df = pd.DataFrame(references_data)
        append_to_csv(references_df, "data/semantic_references.csv")

    append_to_json(failed_paper_ids, "data/semantic_ids_with_failed_references.json")
    append_to_json(papers_with_no_references, "data/semantic_ids_with_no_references.json")

    print(f'Processed {len(semantic_paper_ids)} papers:')
    print(f'- Failed reference lookups: {len(failed_paper_ids)}')
    print(f'- No references: {len(papers_with_no_references)}')
    print(f'- References collected: {len(references_data)}')


if __name__ == "__main__":
    main()
