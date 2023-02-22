# Lecture 2a: Big Data, Hardware Trends, and Apache Spark 
## The Big Data Problem

빅 데이터 문제란 다음과 같다.
 - 빅 데이터를 위한 하드웨어를 어떻게 구성할 것인가
 - 작업을 어떻게 나눌 것인가
 = failure와 slow machine을 어떻게 다룰 것인가
 - 복잡한 작업을 어떻게 MapReduce로 처리할 것인가

Unix shell commands 나 Pandas, R과 같은 기존의 분석 툴은 싱글 머신에서만 작동한다.
All run on a single machine

데이터가 쌓이는 속도는 컴퓨팅 속도보다 빠르다.
데이터는 점점 다양한 곳에서 발생한다. (Web, mobile, scientific ...)

스토리지는 점점 저렴해진다. 18개월마다 2배씩 용량이 늘어난다.

하지만, CPU 속도와 스토리지 병목은 여전하다.

빅 데이터의 예

 > Facebook's daily logs: 60TB  
 > 1,000 genomes project: 200TB  
 > Google web index: 10+ PB  
 > Cost of 1 TB of disk: ~$35  
 > Time to read 1 TB from disk: 3 hours  


이제는 싱글 머신에서만 처리하지 않아야 하고, 또 모든 데이터를 싱글 머신에 모두 저장하지 않아야 한다.
빅 데이터 문제의 유일한 해결책은 커다란 클러스터를 구성해서 데이터를 분산하여 저장하는 것이다.


다음은 수천대의 서버를 묶어 클러스터로 관리하는 구글의 데이터 센터이다.
![](http://www.google.com/about/datacenters/images/2012-transparency.jpg)

어떻게 프로그램하여 관리할까?

## Hardware for Big Data

빅 데이터를 위한 하드웨어는 CPU와 Hard disk를 어떻게 구성하는지가 중요하다.

1990년대에는 한 대의 머신(One big box)에 모든 데이터를 넣어서 관리하였다.
문제는 비싸다는 것이다.
 - 볼륨이 작고 (Low volume)
 - 전용 하드웨어가 필요하다. (All premium hardware)
그리고 여전히 'big' 하지 않다. 

요즘엔 평범한 하드웨어(Consumer-grade hardware, not "gold plated")로 구성한다. 
데스크탑 정도의 서버 여러 대를 사용한다. 여러 대의 보통 컴퓨터를 추가하는 것이 훨씬 저렴하다.

문제는 이들을 관리하는 소프트웨어가 복잡해진다는 것이다.


이런 저렴한 하드웨어를 사용하면 몇가지 문제가 있다.
![](https://cloud.githubusercontent.com/assets/3411007/12370549/4eb5774c-bc58-11e5-93f2-cf02f167ec05.png)
매년 1~5%의 하드디스크와 0.2%의 메모리가 망가진다.
네트워크는 메모리보다 훨씬 느리다. 그리고 네트워크는 하드디스크에서 읽는 것보다도 느리다.
여러 대의 머신을 사용하면 퍼포먼스가 일정하지 않다.
빠르다가도 갑자기 느려질 수 있다.


## Distributing Work

단어를 세는 문제를 생각해보자.
![](https://cloud.githubusercontent.com/assets/3411007/12370573/19a746a6-bc59-11e5-9ac6-7c4809eeeaed.png)


먼저 Hash Table를 사용하는 방법이 있다.
각 단어를 모두 Hash Table에 넣는다.

![](https://cloud.githubusercontent.com/assets/3411007/12370582/63bf24ac-bc59-11e5-894e-c9f1d7ef1894.png)


만약에 단어를 세려는 문서가 매우 크다면 어떻게 될까?


가장 먼저 생각할 수 있는 방법은 큰 문서를 여러 조각으로 나누어서 처리하는 것이다.
그리고 각 부분을 개별적으로 처리한다. 이 경우 각각의 머신은 조각으로 나누어진 문서에서 싱글 머신에서 했던 작업을 그대로 하면 된다.

문서를 4부분으로 나누고, 4대의 머신이 단어를 센다. 그리고 5번째 머신이 모든 결과를 취합한다.
![](https://cloud.githubusercontent.com/assets/3411007/12370608/99dc7b6a-bc5a-11e5-91c2-c70eb87ebdcf.png)

문제는 취합하는 5번째 머신에 있다.
![](https://cloud.githubusercontent.com/assets/3411007/12370610/a0d36ef6-bc5a-11e5-88cc-383fda293031.png)

문서가 매우 매우 크다면, 5번째 머신의 부담은 점점 커진다.

따라서 위와 같은 접근 방식은 좋지 않다.

다음과 같이 5번째 머신의 부담을 계층적으로 나누는 방법도 있다.

![](https://cloud.githubusercontent.com/assets/3411007/12370622/ed4c78e0-bc5a-11e5-9263-1790190559a5.png)

하지만 역시 마지막으로 최종 집계하는 머신은 여전히 부담이다. 

그래서 Divide and Conquer 방식을 이용한다.
![](https://cloud.githubusercontent.com/assets/3411007/12370678/45ab6bde-bc5d-11e5-8d9b-3ce205d4cf82.png)
결과를 한 머신에 저장하지 않고, 단어별로 나눠서 저장한다.
이때, 나눠 저장할 머신은 새 머신일 필요없이 같은 머신에 저장해도 된다.

나눠진 문서를 세를 작업을 `Map`이라고 하고, 취합 하는 작업을 `Reduce`라고 한다.
![](https://cloud.githubusercontent.com/assets/3411007/12370679/4befc3e6-bc5d-11e5-90fa-9612bf56aa10.png)

이것이 구글은 2004년에 논문으로 발표한 MapReduce이다.

결과를 소팅하는 것도 문제 없다.
머신별로 기준을 정하고, 위의 결과를 바탕으로 다시 전송하면 된다.
![](https://cloud.githubusercontent.com/assets/3411007/12370985/72e8cdde-bc68-11e5-8ec6-c322938184a5.png)


이제 고민해야하는 것은
작업을 어떻게 나눌지, 그리고 failure 처리는 어떻게 할지 이다.

데이터를 나누면 반드시 네트워크 통신이 필요하다. 데이터를 한 머신에서 다른 머신으로 전송하는것은 매우 비싼 작업이다.
failure는 생각보다 빈번하다. slow 노드는 더 문제다.

## Failures and Slow Tasks

한 머신이 장애가 발생한 경우, 다시 실행시키면 된다.
![](https://cloud.githubusercontent.com/assets/3411007/12371027/3988aa72-bc69-11e5-9044-73e3a02ae28b.png)

만약 장애가 아닌 느려진 경우, 원래 작업을 중단하고 새로 시작시킨다.
![](https://cloud.githubusercontent.com/assets/3411007/12371025/2c2befa6-bc69-11e5-9b70-f04398cd700d.png)


## Map Reduce and Disk I/O
Map과 Reduce 각각의 동작은 Disk I/O가 발생한다. Mapper는 디스크에 쓰고, Reducer는 디스크에서 읽는다.
![](https://cloud.githubusercontent.com/assets/3411007/12371059/4ddfbdca-bc6a-11e5-8ec3-55b7c9818634.png)

Mapper와 Reducer가 반복적으로 사용되면 Disk I/O는 더더욱 많아진다.
![](https://cloud.githubusercontent.com/assets/3411007/12371061/5ef71dba-bc6a-11e5-88d4-499609fedcec.png)

Disk I/O는 매우 느리다.

## The Spark Computing Framework
메모리 가격은 점점 저렴해지고 있다. 이젠 1MB에 1센트밖에 안한다.
![](https://cloud.githubusercontent.com/assets/3411007/12371117/e880f4a6-bc6b-11e5-96cc-661e626e2bef.png)

Spark는 `in-memory`를 최대한 이용하는 분산 스트리밍 프레임워크이다.

기존에는 매 단계마다 Disk에 쓰기 작업, 읽기 작업이 이루워진다.
![](https://cloud.githubusercontent.com/assets/3411007/12371118/f450d62a-bc6b-11e5-9998-fb436b754c6f.png)
그리고 여러 쿼리를 작업해야하는 경우 쿼리마다 Disk 읽기가 필요했다.
![](https://cloud.githubusercontent.com/assets/3411007/12371121/fe63a822-bc6b-11e5-9771-44b9deb11408.png)

Spark는 각 단계에 쓰기, 읽기 작업을 메모리에서 처리한다.
![](https://cloud.githubusercontent.com/assets/3411007/12371122/04ea3602-bc6c-11e5-9ddd-3a50582b36a7.png)
그리고 여러 쿼리를 수행하는 경우, 데이터를 중간에 메모리에 올려놓고 처리하도록 한다.
![](https://cloud.githubusercontent.com/assets/3411007/12371124/11757e04-bc6c-11e5-81fe-fc759b5b5989.png)

디스크 보다 메모리 작업이 10~100배 빠르다.


## Spark and Map Reduce Differences

다음은 Hadoop의 MapReduce와 Spark를 비교한 자료이다.
![](https://cloud.githubusercontent.com/assets/3411007/12371156/443da48c-bc6d-11e5-9fe3-7449855886f2.png)

아래 그래프를 보면, 메모리 기반의 Spark가 훨씬 빠르다는 것을 알 수 있다.
![](https://cloud.githubusercontent.com/assets/3411007/12371159/4dad402c-bc6d-11e5-8506-70fc53944db0.png)

# Lecture 2b: Spark Essentials

## Python Spark (pySpark)
여기서는 python을 이용하여 Spark를 다룬다. Spark는 크게 Driver프로그램과 Worker프로그램으로 이루어져 있다.  
![](https://cloud.githubusercontent.com/assets/3411007/12371182/70b197fc-bc6e-11e5-8fb7-0e7f87e620df.png)


## Resilient Distributed Datasets (RDDs)
RDD는 immutable이다. 변경(change)할 수 없다. transformation 하거나, action을 수행할 순 있다.
Spark에선 두 가지 연산이 있다. transformation과 action이다.
RDD는 메모리나 디스크에 저장한다.

RDD로 작업하려면 다음과 같은 단계를 거친다.
![](https://cloud.githubusercontent.com/assets/3411007/12371272/ba0cc80c-bc70-11e5-9940-850b7a12bbb3.png)
데이터에서 RDD를 만든다.
그리고 map, filter과 같은 transformation을 적용한다.
마지막으로 collect, count 같은 action을 수행한다.

![](https://cloud.githubusercontent.com/assets/3411007/12371274/c5707c0c-bc70-11e5-8e74-256544850cbb.png)

RDD 만들기 - 메모리에서 읽기
메모리로부터 4개의 파티션으로 나눈 한개의 RDD 생성하기
```python
>>> data = [1, 2, 3, 4, 5]
>>> rDD = sc.parallelize(data, 4)
```

RDD 만들기 - 파일에서 읽기 
glob wildcard 사용 가능
```python
>>> distFile = sc.textFile("data/201404*", 4)
```

## Spark Transformations

| Transformation | Description |
-----------------|--------------
| map(func) | RDD에서 각 원소를 func를 실행시켜 리턴 |
| filter(func) | RDD에서 각 원소 중 func가 true를 리턴하는 것만 취함 |
| distinct([numTasks]) | RDD에서 중복 원소 제거 |
| flatMap(func) | map과 비슷하지만, 리턴값으로 여러 원소를 리턴 가능 |


## Transformations
```python
>>> rdd = sc.parallelize([1, 2, 3, 4])
>>> rdd.map(lambda x: x * 2)
RDD: [1, 2, 3, 4] -> [2, 4, 6, 8]

>>> rdd.filter(lambda x: x % 2 == 0)
RDD: [1, 2, 3, 4] -> [2, 4]

>>> rdd2 = sc.parallelize([1, 4, 2, 2, 3])
>>> rdd.distinct()
RDD: [1, 4, 2, 2, 3] -> [1, 4, 2, 3]

>>> rdd = sc.parallelize([1, 2, 3])
>>> rdd.map(lambda x: [x, x+5])
RDD: [1, 2, 3] -> [[1, 6], [2, 7], [3, 8]]

>>> rdd.flatMap(lambda x: [x, x+5])
RDD: [1, 2, 3] -> [1, 6, 2, 7, 3, 8]
```

```python
lines = sc.textFile("...", 4)
comments = lines.filter(isComment)
```

## Spark Actions

| Actions | Description |
----------|--------------
| reduce(func) | RDD에서 두개의 엘리먼트를 func연산하여 하나의 엘리먼트를 리턴 |
| take(n) | RDD에서 n개를 리턴 |
| collect() | RDD를 array로 변환하여 리턴 |
| takeOrdered(n, key=func) | 오름차순으로 정렬하거나 key를 이용하여 정렬 |


```python
>>> rdd = sc.parallelize([1, 2, 3])
>>> rdd.reduce(lambda a, b: a * b)
Value: 6

>>> rdd.take(2)
Value: [1, 2] # as list

>>> rdd.collect()
Value: [1, 2, 3] # as list

>>> rdd = sc.parallelize([5, 3, 1, 2])
>>> rdd.taskOrdered(3, lambda s: -1 * s)
Value: [5, 3, 2] # as list
```


## Spark Programming Model
```python
lines = sc.textFile("...", 4)
print lines.count()
```
데이터를 읽고, 각 파티션에서 합을 구하고, Driver에서 결과를 취합한다.

![](https://cloud.githubusercontent.com/assets/3411007/12371523/b7c0c284-bc79-11e5-9063-ebf355f44e10.png)


```python
lines = sc.textFile("...", 4)
comments = lines.filter(isComment)
print lines.count(), comments.count()
```
데이터를 '다시' 읽고, 각 파티션에서 합을 구하고, Driver에서 결과를 취합한다.

![](https://cloud.githubusercontent.com/assets/3411007/12371533/0ba437c8-bc7a-11e5-8e08-b621e049f8ac.png)


## Caching RDDs
```python
lines = sc.textFile("...", 4)
lines.cache() # dave, don't recompute!
comments = lines.filter(isComment)
print lines.count(), comments.count()
```
이전의 예제에선 데이터를 두번 읽었다. 하지만 `cache()`를 이용하면 매번 디스크에서 읽지 않고, 메모리에서 읽는다. 따라서 훨씬 빠르다.

![](https://cloud.githubusercontent.com/assets/3411007/12371547/95e8f414-bc7a-11e5-917a-0ce6c691445d.png)

## Spark Program Lifecycle
외부 데이터를 읽어 RDD를 만든다. `transform`은 RDD를 변환하는데, Lazy하게 작동한다. `transform`을 지정하는 것만으로는 작업을 수행하진 않는다. `cache()`를 사용하면 한번 디스크에서 읽은 RDD를 재사용할 수 있게 한다. `action`으로 실제 작업을 병렬로 수행하고, 결과를 도출한다.


## Spark Key-Value RDDs
Spark에도 Key-Value를 지원한다.
```python
>>> rdd = sc.parallelize([(1, 2), (3, 4)])
RDD: [(1, 2), (3, 4)]
```

Key-Value Transformation | Description
-------------------------|-------------
reduceByKey(func) | key끼리 reduce연산 |
sortByKey() | key로 정렬한 (K,V) pairs를 리턴 |
groupByKey() | (K, Iterable<V>) pairs를 리턴 |

```python
>>> rdd = sc.parallelize([(1, 2), (3, 4), (3, 6)])
>>> rdd.reduceByKey(lambda a, b: a + b)
RDD: [(1, 2), (3, 4), (3, 6)] -> [(1, 2), (3, 10)]

>>> rdd2 = sc.parallelize([(1, 'a'), (2, 'c'), (1, 'b')])
>>> rdd2.sortByKey()
RDD: [(1, 'a'), (2, 'c'), (1, 'b')] -> [(1, 'a'), (1, 'b'), (2, 'c')]

>>> rdd3 = sc.parallelize([(1, 'a'), (2, 'c'), (1, 'b')])
>>> rdd3.groupByKey()
RDD: [(1, 'a'), (2, 'c'), (1, 'b')] -> [(1, 'a', 'b), (2, 'c')]
```

 > groupByKey()는 많은 데이터 이동과 연산이 필요한 작업이다.



## pySpark Closures
Spark는 자동으로 closures를 만들어 worker에 전달한다. 즉 각 함수는 worker 상에서 수행된다. 그리고 전역 변수를 모든 worker들이 사용할 수 있다. 하지만 전역 변수를 worker에서 변경해도, Driver로 전달되진 않는다. 그리고 worker들간의 어떤 communication도 없다.

여기서 문제점이 있다.
만약 전역 변수가 매우 크다면 worker에 매번 전연 변수를 전달해야한다.
그리고 반복적으로 같은 전역 변수를 사용하면, 그때마다 매번 전달해야한다.

pySpark에선 두 가지 타입의 공유 변수를 제공한다.  
Broadcast Variables와 Accumulators이다.

Broadcast Variables는 효율적으로 큰 read-only 데이터를 모든 worker에게 전달 할 수 있다.
Accumulators는 worker로 부터 집계한 결과를 driver로 전달한다. driver만 accumulator에 접근할 수 있고, worker는 write-only이다.

driver에선 broadcast에 변수를 지정하기만 하면 되고
```python
# At the driver:
>>> broadcastVar = sc.broadcast([1, 2, 3])
```

worker에선 `broadcastVar.value`로 read-only 값을 읽을 수 있다.
```python
# At the worker
>>> broadcastVar.value
[1, 2, 3]
```


broadcast를 사용하지 않은 예이다. signPrefixes는 전역 변수로, lookup tables의 역할을 한다.
map을 통한 transform에서 매번 signPrefixes 전역 변수가 전달된다.
```python
signPrefixes = loadCallSignTable()

def processSignCount(sign_count, signPrefixes):
  country = lookupCountry(sign_count[0], signPrefixes)
  count = sign_count[1]
  return (country, count)

countryContackCounts = contactCounts.map(processSignCount).reduceByKey(lambda x, y: x + y)
```


이것을 broadcast를 사용하면 훨씬 효율적이다.
worker closure인 processSignCount에서 전달받은 broadcast 객체 signPrefixes를 통해 전역 변수에 접근할 수 있다.
```python
signPrefixes = sc.broadcast(loadCallSignTable())

def processSignCount(sign_count, signPrefixes):
  country = lookupCountry(sign_count[0], signPrefixes.value)
  count = sign_count[1]
  return (country, count)

countryContackCounts = contactCounts.map(processSignCount).reduceByKey(lambda x, y: x + y)
```


## Spark Accumulators
Accumulator는 더하기만 할 수 있는 변수이다. 병렬적으로 갯수를 세거나 합을 구할 때 유용하다. 그리고 오직 Driver만 이 accumulator 값을 읽을 수 있다. 여기서 한가지 중요한 점은, 각 task에서 accumulator 변수에 접근하기 위해서 global 키워드를 이용해야 한다는 점이다.
```python
>>> accum = sc.accumulator(0)
>>> rdd = sc.parallelize([1, 2, 3, 4])
>>> def f(x):
>>>   global accum
>>>   accum += x

>>> rdd.foreach(f)
>>> accum.value
Value: 10
```

Accumulators Example - Counting empty lines
다음은 파일에서 빈 라인을 찾아 개수를 세는 프로그램이다.
```python
file = sc.textFile(inputFile)
blankLines = sc.accumulator(0

def extractCallSigns(line):
  global blankLines
  if (line = "")
    blankLines += 1
  return line.split(" ")

callSigns = file.flatMap(extractCallSigns)
print "Blank lines: %d" % blankLines.value
```
파일로 부터 rdd를 만들고, accumulator변수를 0으로 세팅한다.
extractCallSigns를 task로 등록하고, task에선 accumulator 변수인 blankLines를 global로 선언한다.
빈 라인이면 accumulator 변수에 1을 더한다.  
그리고 각 라인을 공백으로 분리하여 그 결과를 리스트로 반환한다. 즉 단어들로 쪼개어 리스트로 반환한다. `flatMap()`으로 호출하였으므로 최종 결과는 문서의 모든 단어들의 리스트일 것이다. blankLines는 driver에서 `blankLines.value`로 그 값을 읽을 수 있다.
  
worker의 task에서는 accumulator의 값을 읽을 수 없다. 오직 쓰기만 가능하다. (write-only variables)  
그리고 accumulator는 'action'과 'transformation'에서 사용할 수 있는데, action에서 사용할 경우 각 task가 accumulator를 한번씩 업데이트 했음을 보장해주지만, **transformation에선 보장해주지 않는다.**  
  
accumulator는 integer, double. long, float과 같은 타입을 지원하고, custom type도 가능하다.
