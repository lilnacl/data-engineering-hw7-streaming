import json

import pytest
import requests


def test_clean_text_preserves_html_block_boundaries():
    from src.model import clean_text

    assert clean_text(
        '<p>Go &amp; SQL<br>В команде</p><ul><li>Первый</li>'
        '<li>Второй</li></ul><p>Удалённо</p>'
    ) == 'Go & SQL\nВ команде\nПервый\nВторой\nУдалённо'


def test_split_text_overlaps_and_preserves_tail():
    from src.model import split_text

    assert split_text('abcdefghijklmnop', max_chars=6, overlap=2) == [
        'abcdef', 'efghij', 'ijklmn', 'mnop',
    ]


def test_split_text_rejects_nonadvancing_overlap():
    from src.model import split_text

    with pytest.raises(ValueError):
        split_text('abcdef', max_chars=3, overlap=3)


@pytest.mark.parametrize(
    ('labels', 'expected'),
    [
        (['офис', 'удалённо', 'гибрид'], 'гибрид'),
        (['офис', 'удалённо'], 'удалённо'),
        (['не указано', 'офис'], 'офис'),
        ([], 'не указано'),
    ],
)
def test_merge_work_formats_uses_priority(labels, expected):
    from src.model import merge_work_formats

    assert merge_work_formats(labels) == expected


@pytest.fixture
def fake_chat(monkeypatch):
    def install(*replies):
        calls = []
        pending = iter(replies)

        def post(self, url, *, json, timeout):
            calls.append((url, json, timeout))
            return next(pending)

        monkeypatch.setattr(requests.Session, 'post', post)
        return calls

    return install


def chat_response(value, *, status=200):
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps({
        'message': {'role': 'assistant', 'content': json.dumps({'value': value})},
        'prompt_eval_count': 17,
        'eval_count': 6,
    }).encode()
    return response


def test_ask_posts_structured_chat_request(fake_chat):
    from src.model import Model

    calls = fake_chat(chat_response('middle'))
    result = Model(endpoint='http://localhost:9000/', model='qwen3:4b').ask(
        'Middle Go-разработчик', 'Пишем API', 'grade',
    )
    [(url, payload, timeout)] = calls
    assert url == 'http://localhost:9000/api/chat'
    assert timeout == 180
    assert payload['think'] is False
    assert payload['stream'] is False
    assert payload['keep_alive'] == '30m'
    assert payload['model'] == 'qwen3:4b'
    assert payload['options'] == {
        'temperature': 0, 'num_ctx': 8192, 'num_predict': 64, 'num_thread': 4,
    }
    assert payload['format']['properties']['value']['enum'] == [
        'junior', 'middle', 'senior', 'lead',
    ]
    assert 'Middle Go-разработчик' in payload['messages'][-1]['content']
    assert 'Пишем API' in payload['messages'][-1]['content']
    assert result.keys() == {'value', 'seconds', 'prompt_tokens', 'output_tokens'}
    assert result['value'] == 'middle'
    assert result['seconds'] >= 0
    assert (result['prompt_tokens'], result['output_tokens']) == (17, 6)


def test_ask_retries_invalid_enum_with_context(fake_chat, caplog):
    from src.model import Model

    calls = fake_chat(chat_response('remote'), chat_response('удалённо'))
    assert Model().ask('Go', 'Из дома', 'work_format')['value'] == 'удалённо'
    assert len(calls) == 2
    assert calls[0][1]['format']['properties']['value']['enum'] == [
        'офис', 'гибрид', 'удалённо', 'не указано',
    ]
    assert 'work_format' in caplog.text
    assert 'remote' in caplog.text


def test_ask_raises_after_second_invalid_enum(fake_chat):
    from src.model import Model

    calls = fake_chat(chat_response('intern'), chat_response('principal'))
    with pytest.raises(RuntimeError, match='grade'):
        Model().ask('Go', '', 'grade')
    assert len(calls) == 2


def test_ask_retries_temporary_http_status(fake_chat):
    from src.model import Model

    calls = fake_chat(chat_response('senior', status=503), chat_response('lead'))
    assert Model().ask('Go', '', 'grade')['value'] == 'lead'
    assert len(calls) == 2


def test_ask_fails_immediately_on_permanent_http_error(fake_chat):
    from src.model import Model

    calls = fake_chat(chat_response('senior', status=404))
    with pytest.raises(RuntimeError, match='404'):
        Model().ask('Go', '', 'grade')
    assert len(calls) == 1


def test_predict_uses_full_grade_text_and_merges_format_chunks(fake_chat):
    from src.model import Model

    text = 'А' * 1800 + 'Гибрид'
    calls = fake_chat(chat_response('senior'), chat_response('офис'), chat_response('гибрид'))
    result = Model().predict('Go', f'<p>{text}</p>', chunked=True)
    assert result['grade'] == result['grade_call']['value'] == 'senior'
    assert result['work_format'] == result['format_call']['value'] == 'гибрид'
    assert [part['value'] for part in result['format_call']['parts']] == ['офис', 'гибрид']
    assert result.keys() == {'grade', 'work_format', 'seconds', 'grade_call', 'format_call'}
    messages = [call[1]['messages'] for call in calls]
    assert text in messages[0][-1]['content']
    assert 'Гибрид' not in messages[1][-1]['content']
    assert text[-206:] in messages[2][-1]['content']
    assert messages[1][0] == messages[2][0]


def test_work_format_uses_one_call_by_default(fake_chat):
    from src.model import Model

    text = 'А' * 2000
    calls = fake_chat(chat_response('не указано'))
    result = Model().work_format('Go', f'<p>{text}</p>')
    assert result['value'] == 'не указано'
    assert result.keys() == {'value', 'seconds', 'parts'}
    assert len(result['parts']) == len(calls) == 1
    assert text in calls[0][1]['messages'][-1]['content']
    assert '<p>' not in calls[0][1]['messages'][-1]['content']
