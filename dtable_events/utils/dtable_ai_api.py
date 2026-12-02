import requests
import time
import logging
from dtable_events.utils import get_file_ext, process_pdf_to_images
from dtable_events.utils.constants import EXTRACT_TEXT_SUPPORTED_FILES
import jwt

from dtable_events.app.config import DTABLE_PRIVATE_KEY

logger = logging.getLogger(__name__)


class DTableAIAPIError(Exception):
    pass

def gen_headers():
    payload = {'exp': int(time.time()) + 300, }
    token = jwt.encode(payload, DTABLE_PRIVATE_KEY, algorithm='HS256')
    return {"Authorization": "Token %s" % token}


class DTableAIAPI:
    def __init__(self, org_id, dtable_uuid, seatable_ai_server_url):
        self.org_id = org_id
        self.dtable_uuid = dtable_uuid
        self.seatable_ai_server_url = seatable_ai_server_url


    def summarize(self, content, summary_prompt):
        if not content or not content.strip():
            return ''
        
        data = {
            'content': f'content:{content}',
            'org_id': self.org_id,
            'dtable_uuid': self.dtable_uuid,
            'summary_prompt': summary_prompt,
        }
        
        url = f'{self.seatable_ai_server_url}/api/v1/ai/text-summarize/'
        headers = gen_headers()
        response = requests.post(url, json=data, headers=headers, timeout=180)
        
        if response.status_code == 200:
            result = response.json()
            return result.get('summary', '')
        else:
            logger.error('request failed: %s %s, status_code=%s, response=%s',
                         response.request.method, response.request.url, response.status_code, response.text[:2000])
            raise DTableAIAPIError(f"Failed to summarize text: {response.text}")

    def classify(self, content, classify_prompt=''):
        if not content or not content.strip():
            return []
        
        data = {
            'content': content,
            'org_id': self.org_id,
            'dtable_uuid': self.dtable_uuid,
            'classify_prompt': classify_prompt,
        }
        
        url = f'{self.seatable_ai_server_url}/api/v1/ai/classification/'
        headers = gen_headers()
        response = requests.post(url, json=data, headers=headers, timeout=180)
        
        if response.status_code == 200:
            result = response.json()
            classification = result.get('classification', [])
            return classification
        else:
            logger.error('request failed: %s %s, status_code=%s, response=%s',
                         response.request.method, response.request.url, response.status_code, response.text[:2000])
            raise DTableAIAPIError(f"Failed to classify text: {response.text}")

    def ocr(self, file_name, file_content):
        file_ext = get_file_ext(file_name)
        if file_ext not in EXTRACT_TEXT_SUPPORTED_FILES:
            raise DTableAIAPIError(f"Unsupported file format: {file_ext}")

        if file_ext.lower() == '.pdf':
            try:
                image_pages = process_pdf_to_images(file_content, max_pages=5)
            except Exception as e:
                raise DTableAIAPIError(f"PDF processing failed: {e}")
        else:
            image_pages = [file_content]

        data = {
            'org_id': self.org_id,
            'dtable_uuid': self.dtable_uuid,
        }
        
        url = f'{self.seatable_ai_server_url}/api/v1/ai/ocr/'
        headers = gen_headers()
        
        files = []
        for i, image_data in enumerate(image_pages):
            files.append(('file', (f'page_{i}.jpg', image_data, 'image/jpeg')))
        
        response = requests.post(url, data=data, files=files, headers=headers, timeout=180)
        
        if response.status_code == 200:
            result = response.json()
            return result.get('ocr_result', '')
        else:
            logger.error('request failed: %s %s, status_code=%s, response=%s',
                         response.request.method, response.request.url, response.status_code, response.text[:2000])
            raise DTableAIAPIError(f"Failed to ocr file: {response.text}")

    def extract(self, content, extract_fields, extract_prompt):
        """Extract specific information from content based on field descriptions"""
        if not content or not content.strip():
            return {}
        
        data = {
            'content': content,
            'org_id': self.org_id,
            'dtable_uuid': self.dtable_uuid,
            'extract_fields': extract_fields,
            'extract_prompt': extract_prompt,
        }
        
        url = f'{self.seatable_ai_server_url}/api/v1/ai/extract/'
        headers = gen_headers()
        response = requests.post(url, json=data, headers=headers, timeout=180)
        
        if response.status_code == 200:
            result = response.json()
            return result.get('extracted_data', {})
        else:
            logger.error('request failed: %s %s, status_code=%s, response=%s',
                         response.request.method, response.request.url, response.status_code, response.text[:2000])
            raise DTableAIAPIError(f"Failed to extract information: {response.text}")

    def custom(self, content):
        """Execute custom AI processing with user-defined prompt"""
        if not content or not content.strip():
            return ''
        
        data = {
            'content': content,
            'org_id': self.org_id,
            'dtable_uuid': self.dtable_uuid,
        }
        
        url = f'{self.seatable_ai_server_url}/api/v1/ai/custom/'
        headers = gen_headers()
        response = requests.post(url, json=data, headers=headers, timeout=180)
        
        if response.status_code == 200:
            result = response.json()
            return result.get('result', '')
        else:
            logger.error('request failed: %s %s, status_code=%s, response=%s',
                         response.request.method, response.request.url, response.status_code, response.text[:2000])
            raise DTableAIAPIError(f"Failed to process custom AI request: {response.text}")

    def recognize_chinese_invoice(self, file_name, file_content):
        data = {
            'org_id': self.org_id,
            'dtable_uuid': self.dtable_uuid,
        }
        
        url = f'{self.seatable_ai_server_url}/api/v1/ai/chinese-invoice-recognition/'
        headers = gen_headers()
        
        files = {'file': (file_name, file_content, 'application/octet-stream')}
        
        response = requests.post(url, data=data, files=files, headers=headers, timeout=30)
        
        if response.status_code == 200:
            result = response.json()
            return result.get('result', {})
        else:
            logger.error('request failed: %s %s, status_code=%s, response=%s',
                         response.request.method, response.request.url, response.status_code, response.text[:2000])
            raise DTableAIAPIError(f"Failed to recognize Chinese invoice: {response.text}")
