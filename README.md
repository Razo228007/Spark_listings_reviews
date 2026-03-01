\# Spark Listings \& Reviews Analysis



This project contains a PySpark script (`excersises\_PySpark.py`) that performs data analysis on Airbnb listings and reviews.



\## Description



The script loads Airbnb data from two CSV files:



1\. `listings\_price\_exercise.csv` - information about listings (id, name, price, room type, etc.)

2\. `reviews\_PySpark.csv` - reviews for each listing (listing\_id, comments, date, etc.)



The script performs four exercises:



1\. Categorizes listings into \*\*Budget\*\*, \*\*Mid range\*\*, and \*\*Luxury\*\* based on price.

2\. Performs \*\*sentiment analysis\*\* on reviews by counting positive and negative words and calculating an overall sentiment score.

3\. Identifies the \*\*top 5 listings\*\* by average comment length (considering only listings with at least 2 reviews).

4\. Calculates the \*\*average number of days passed\*\* from the first review for each listing without using a UDF.



\## CSV File Format



\### `listings\_price\_exercise.csv`



| Column Name | Type     | Description                 |

|------------|---------|-----------------------------|

| id         | Integer | Unique listing identifier    |

| name       | String  | Listing name                |

| price      | Float   | Price per night             |

| room\_type  | String  | Type of room (e.g., Entire home, Private room) |

| host\_id    | Integer | Host identifier (optional) |



\### `reviews\_PySpark.csv`



| Column Name | Type     | Description                 |

|------------|---------|-----------------------------|

| listing\_id | Integer | Listing identifier          |

| comments   | String  | Review text                 |

| date       | String  | Review date in `yyyy-MM-dd` format |



> \*\*Note:\*\* Both CSV files should be placed in the same folder as the script. Update the paths in the script if they are in a different location.



\## Usage



Run the script using:



```bash

python excersises\_PySpark.py

