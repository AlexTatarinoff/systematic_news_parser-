# %% [code]
import time
import math
import random
import requests
import json
import pandas as pd
import numpy as np
from datetime import datetime, date, timezone, timedelta
import re
import sys
import psycopg2
from psycopg2.extras import execute_values
import traceback


# --- ПЕРЕВОДИМ ТАЙМСТЕМП В ДАТУ, а можем и ДАТУ В ТАЙМСТЕМП ---

def timestamp_transforming(tmstamp=None, date_string=None):
    '''
    преобразования таймстемпа. 
    Если задан таймстемп - выдаём соотв. ему дату
    Если задана дата - выдаём её таймстемп
    date_string строка в формате "15.12.2025 02:35:00" (дата - ДД-ММ-ГГГГ)

    Если заданы оба аргумента, возвращает только дату, соответствующую таймстемпу
    '''

    if tmstamp:
        readable_date = datetime.fromtimestamp(tmstamp).strftime('%d.%m.%Y %H:%M')
        return readable_date

    elif date_string:
        date_object = datetime.strptime(date_string, "%d.%m.%Y %H:%M:%S")
        return date_object.timestamp()    
    
    else:
        print('При вызове функции не задан ни таймстемп, ни дата строкой, возвращаю None')
        return None


def sec_to_mn_sec(sec):
    '''
    util для перевода сек в часы, минуты и сек
    '''
    total_seconds = sec
    minutes = total_seconds // 60  # Получаем минуты
    if minutes >= 60:
        hours = minutes // 60
        minutes = minutes % 60
    else:
        hours = 0
    seconds = total_seconds % 60  # Остаток — это секунды
    return int(hours), int(minutes), int(seconds)

def format_duration(sec, days=0):
    '''
    Берём секунды и отдаём форматированную строку вида минуты-секунды,
    например: "102 мин. 17 с."
    days здесь только для таймдельты, которая, поросёнка, выдаёт отдельно секунды и дни
    '''
    hours, min, sec = sec_to_mn_sec(sec)
    if days != 0:
        formatted = str(days)+' д. '
    else:
        formatted = ''
    if hours != 0:
        formatted += f'{hours} ч. '
    if min != 0:
        formatted += f'{min} мин. '
    if sec != 0:
        formatted += f'{sec} c.'
    # else:
    return formatted.strip()

# по факту не юзаю
def emodji_remover(orig_text):
    '''
    убираем из текста всё, что не буквы-цифры-пунктуация и символы вроде $, ^
    упд. так и не стал это юзать, в тайтлах статей эмодзи в основном отображаются
    '''

    # \p{L} — любые буквы, \p{N} — цифры, \p{P} — вся пунктуация, \s — пробелы
    clean_text = regex.sub(r'[^\p{L}\p{N}\p{P}\s$^<>|~`]', '', orig_text).strip()

    return clean_text