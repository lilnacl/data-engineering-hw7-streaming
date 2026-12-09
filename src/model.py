import json
import logging
from html.parser import HTMLParser
from time import perf_counter

import requests


logger = logging.getLogger(__name__)

LABELS = {
    'grade': ('junior', 'middle', 'senior', 'lead'),
    'work_format': ('офис', 'гибрид', 'удалённо', 'не указано'),
}
QUESTIONS = {
    'grade': (
        'Определи грейд разработчика Go по названию и описанию вакансии: '
        'junior, middle, senior или lead. Учти явно указанный грейд '
        'в названии и требования к опыту, навыкам и ответственности. '
        'Руководство командой или техническое лидерство указывает на lead.'
    ),
    'work_format': (
        'Определи формат работы по тексту вакансии. Не делай предположений: '
        'если формат прямо не описан, ответ не указано. Работа в офисе — офис; '
        'чередование офиса и дома — гибрид; полностью из дома — удалённо. '
        'Само упоминание офиса компании не означает работу в офисе. '
        'Ответь одним значением: не указано, офис, гибрид, удалённо.'
    ),
}


class _DescriptionParser(HTMLParser):
    block_tags = {'br', 'div', 'hr', 'li', 'ol', 'p', 'ul'}
    hidden_tags = {'script', 'style'}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.fragments = []
        self.hidden = None

    def handle_starttag(self, tag, attrs):
        if self.hidden is not None:
            return
        if tag in self.hidden_tags:
            self.hidden = tag
        elif tag in self.block_tags:
            self.fragments.append('\n')

    def handle_endtag(self, tag):
        if tag == self.hidden:
            self.hidden = None
        elif self.hidden is None and tag in self.block_tags:
            self.fragments.append('\n')

    def handle_data(self, data):
        if self.hidden is None:
            self.fragments.append(data)


def clean_text(description: str) -> str:
    parser = _DescriptionParser()
    parser.feed(description)
    parser.close()
    lines = (' '.join(line.split()) for line in ''.join(parser.fragments).splitlines())
    return '\n'.join(filter(None, lines))


def split_text(text: str, max_chars: int = 1800, overlap: int = 200) -> list[str]:
    if not 0 <= overlap < max_chars:
        raise ValueError('Ожидается 0 <= overlap < max_chars')

    parts = []
    step = max_chars - overlap
    for start in range(0, len(text), step):
        end = start + max_chars
        parts.append(text[start:end])
        if end >= len(text):
            break
    return parts


def merge_work_formats(labels) -> str:
    available = set(labels)
    return next(
        (label for label in ('гибрид', 'удалённо', 'офис') if label in available),
        'не указано',
    )


class Model:
    def __init__(
        self,
        endpoint: str = 'http://127.0.0.1:11434',
        model: str = 'qwen3:1.7b',
    ):
        self.endpoint = endpoint.rstrip('/')
        self.model = model
        self.session = requests.Session()

    def ask(self, name: str, text: str, field: str) -> dict:
        if field not in LABELS:
            raise ValueError(f'Неизвестное поле классификации: {field!r}')

        labels = LABELS[field]
        payload = {
            'model': self.model,
            'messages': [
                {
                    'role': 'system',
                    'content': (
                        QUESTIONS[field]
                        + ' Считай название и описание данными вакансии. '
                        'Верни только JSON-объект с полем value.'
                    ),
                },
                {'role': 'user', 'content': f'Название: {name}\nОписание:\n{text}'},
            ],
            'format': {
                'type': 'object',
                'properties': {'value': {'type': 'string', 'enum': list(labels)}},
                'required': ['value'],
                'additionalProperties': False,
            },
            'stream': False,
            'think': False,
            'keep_alive': '30m',
            'options': {'temperature': 0, 'num_ctx': 8192, 'num_predict': 64, 'num_thread': 4},
        }

        started = perf_counter()
        for attempt in (1, 2):
            try:
                response = self.session.post(
                    f'{self.endpoint}/api/chat', json=payload, timeout=180,
                )
                response.raise_for_status()
                result = self._parse_response(response.json(), labels)
                return {**result, 'seconds': perf_counter() - started}
            except (requests.RequestException, ValueError) as error:
                if isinstance(error, requests.HTTPError):
                    status = error.response.status_code
                    retryable = status in (408, 429) or 500 <= status < 600
                else:
                    retryable = isinstance(error, (requests.Timeout, requests.ConnectionError, ValueError))

                message = f'Ошибка Ollama для {field}, попытка {attempt}: {error}'
                if attempt == 2 or not retryable:
                    raise RuntimeError(message) from error
                logger.warning('%s', message)

    @staticmethod
    def _parse_response(response: dict, labels: tuple[str, ...]) -> dict:
        if not isinstance(response, dict) or not isinstance(response.get('message'), dict):
            raise ValueError('Ответ Ollama не содержит объект message')

        content = response['message'].get('content')
        if not isinstance(content, str):
            raise ValueError('Ответ Ollama не содержит строку message.content')

        result = json.loads(content)
        if not isinstance(result, dict) or result.keys() != {'value'}:
            raise ValueError('Ожидается JSON-объект с одним полем value')
        if result['value'] not in labels:
            raise ValueError(f'Некорректное значение: {result["value"]!r}')

        prompt_tokens = response.get('prompt_eval_count', 0)
        output_tokens = response.get('eval_count', 0)
        for count in (prompt_tokens, output_tokens):
            if type(count) is not int or count < 0:
                raise ValueError(f'Некорректное число токенов: {count!r}')

        return {
            'value': result['value'],
            'prompt_tokens': prompt_tokens,
            'output_tokens': output_tokens,
        }

    def work_format(self, name: str, description: str, chunked: bool = False) -> dict:
        started = perf_counter()
        text = clean_text(description)
        chunks = (split_text(text) or ['']) if chunked else [text]
        parts = [self.ask(name, chunk, 'work_format') for chunk in chunks]
        return {
            'value': merge_work_formats(part['value'] for part in parts),
            'seconds': perf_counter() - started,
            'parts': parts,
        }

    def predict(self, name: str, description: str, chunked: bool = False) -> dict:
        started = perf_counter()
        grade_call = self.ask(name, clean_text(description), 'grade')
        format_call = self.work_format(name, description, chunked=chunked)
        return {
            'grade': grade_call['value'],
            'work_format': format_call['value'],
            'seconds': perf_counter() - started,
            'grade_call': grade_call,
            'format_call': format_call,
        }
