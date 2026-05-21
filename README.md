# book-kafka-eda

배치 기반 도서 프로모션 시스템의 데이터 정합성 문제를 Kafka EDA로 전환해 해결하는 실습 프로젝트

올리브영 테크블로그 [45분 배치에서 준실시간으로](https://oliveyoung.tech/2026-04-22/display-benefits-migration/)의 구조를 Book 도메인으로 재해석했습니다.


## Problem

```
[기존 문제 — 배치 단일 프로시저 방식]

Spring Batch (주기적 실행)
  → BOOK_DISPLAY_INFO 전체 재갱신
  → 카드 목록: gift_status = ACTIVE  ❌
  → 실제 DB:   remaining_quantity = 0 (이미 마감)

고객이 카드에서 "선착순 증정" 태그를 보고 상세 진입
→ 혜택이 이미 마감된 상태 → 데이터 정합성 깨짐
```

<img width="628" height="348" alt="스크린샷 2026-05-14 오후 5 34 08" src="https://github.com/user-attachments/assets/78e11521-76ac-435a-a846-3c9594961a26" />


## Solution

```
[EDA 전환 — Kafka 이벤트 기반]

선착순 구매 발생
  → GIFT_PROMOTION.remaining_quantity 감소
  → Kafka topic: book.promotion.gift 이벤트 발행
  → Consumer: BOOK_DISPLAY_INFO 즉시 UPSERT
  → 카드/상세 모두 동일한 최신 데이터 반영  
```

<img width="640" height="432" alt="스크린샷 2026-05-15 오전 10 36 41" src="https://github.com/user-attachments/assets/8ad7a8c6-2a4b-4fe6-9ca2-e98ba5e024fd" />

</br>

## 데이터

국립중앙도서관의 [도서데이터 5만건](https://www.bigdata-culture.kr/bigdata/user/data_market/detail.do?id=63513d7b-9b87-4ec1-a398-0a18ecc45411)을 정제하여 사용했습니다.

<img width="2582" height="738" alt="image" src="https://github.com/user-attachments/assets/e417517b-59eb-452c-a4e7-5d26c207bd99" />

</br>

## 시나리오

| 문서 | 설명 |
|------|------|
| [procedure_scenario.md](https://github.com/choiao0/book-kafka-eda/blob/main/src/main/resources/procedure_scenario.md) | 배치 프로시저 기반 구조에서 발생하는 데이터 정합성 문제 재현 |
| [kafka_scenario.md](https://github.com/choiao0/book-kafka-eda/blob/main/src/main/resources/kafka_scenario.md) | Kafka 이벤트 스트림 기반으로 전환 후 정합성 개선 과정 |

<!--
## 구현 과정

<img width="738" height="548" alt="스크린샷 2026-05-12 오후 8 37 11" src="https://github.com/user-attachments/assets/156fdf81-1849-4652-bf80-d3944f8196ca" />
<img width="738" height="433" alt="스크린샷 2026-05-12 오후 8 37 29" src="https://github.com/user-attachments/assets/e2dc2220-287b-4bb5-b3c4-448bbf07f126" />
<img width="738" height="236" alt="스크린샷 2026-05-12 오후 8 37 49" src="https://github.com/user-attachments/assets/97623a6e-00d7-4adc-9b61-61f45d229036" />

-->

</br>

## Database Schema

### ERD 설계

<!--<img width="1440" height="2024" alt="image" src="https://github.com/user-attachments/assets/2d7903cc-a98d-4e98-a2f0-7924446ad072" />-->
<img width="800" height="700" alt="image" src="https://github.com/user-attachments/assets/0864cbd8-45bd-4b38-a499-56fa951864c7" />


| 테이블 | 설명 |
|--------|------|
| `BOOK` | 도서 마스터 (isbn, 정가 등 불변 데이터) |
| `BESTSELLER_PROMOTION` | 베스트셀러 순위 (list_type으로 주간/월간 구분) |
| `DISCOUNT_PROMOTION` | 할인 정보 (valid_from/until로 유효 기간 관리) |
| `GIFT_PROMOTION` | 선착순 증정 (**핵심 문제 테이블**, remaining_quantity 실시간 감소) |
| `BOOK_DISPLAY_INFO` | 전시 집계 테이블 (카드/상세가 이 테이블 단일 조회) |
| `BATCH_JOB_LOG` | Spring Batch 실행 이력 |
| `KAFKA_EVENT_LOG` | 이벤트 발행/소비 이력 |

</br>

## 개선 효과

1. 데이터 정합성 개선
   - 개선 전
     - 상품 상세 화면은 원본 테이블을 직접 조회하고, 상품 목록 화면은 배치 결과 테이블을 조회했기 때문에 두 화면 간 상태 불일치가 발생했습니다.

   - 개선 후 
     - Kafka 이벤트 기반 구조에서는 `gift_promotion` 상태 변경 시 `book_display_info`를 즉시 갱신하므로, 상품 목록과 상세 화면의 상태 차이를 줄일 수 있습니다.


2. DB I/O 감소

   - 개선 전 배치 구조는 `book_display_info` 전체 프로모션 데이터를 반복적으로 재계산해 불필요한 DB I/O가 있었습니다.
            <img width="1245" height="49" alt="스크린샷 2026-05-15 오전 10 53 51" src="https://github.com/user-attachments/assets/5879b06f-a5d3-4322-bfe8-d766b328f736" />

   - kafka 이벤트 스트림 기반 구조로 개선 후, 변경된 상품의 이벤트만 처리하므로 불필요한 전체 조회와 갱신을 줄일 수 있었습니다.
            <img width="1255" height="84" alt="스크린샷 2026-05-15 오전 10 59 46" src="https://github.com/user-attachments/assets/ee0e7ab4-c6c0-4143-88aa-2fda44a06833" />

</br>

## 결과 요약
            
<img width="751" height="497" alt="스크린샷 2026-05-15 오전 11 03 58" src="https://github.com/user-attachments/assets/fcec7f3f-0ebd-4b25-95aa-06266b4524a9" />
<img width="751" height="426" alt="스크린샷 2026-05-15 오전 11 04 18" src="https://github.com/user-attachments/assets/6940bcf8-fb43-44f2-8b03-25a0f2c98fae" />


</br>

## Tech Stack

| 구분 | 기술 |
|------|------|
| Language | Java 17 |
| Framework | Spring Boot 3, Spring Batch, Spring Kafka |
| Database | MySQL 8 |
| Message Broker | Apache Kafka |
| Infra | Docker, Docker Compose |
| UI | Kafdrop (Kafka 모니터링) |

</br>

## 📎 References

- [올리브영 테크블로그 — 45분 배치에서 준실시간으로](https://oliveyoung.tech/2026-04-22/display-benefits-migration/)
