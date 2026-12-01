# Domain Models (GDL Schema)

## Region (PostgreSQL)
Annotations: 

Fields:
- `regionName` (String) 

## Country (PostgreSQL)
Annotations: 

Fields:
- `countryName` (String) 

## Location (PostgreSQL)
Annotations: 

Fields:
- `streetAddress` (String) 
- `postalCode` (String) 
- `city` (String) 
- `stateProvince` (String) 

## Department (PostgreSQL)
Annotations: 

Fields:
- `departmentName` (String) - Required

## Task (PostgreSQL)
Annotations: 

Fields:
- `title` (String) 
- `description` (String) 

## Employee (PostgreSQL)
Annotations: 

Fields:
- `firstName` (String) 
- `lastName` (String) 
- `email` (String) 
- `phoneNumber` (String) 
- `hireDate` (Datetime) 
- `salary` (Long) 
- `commissionPct` (Long) 

## Job (PostgreSQL)
Annotations: 

Fields:
- `jobTitle` (String) 
- `minSalary` (Long) 
- `maxSalary` (Long) 

## JobHistory (PostgreSQL)
Annotations: 

Fields:
- `startDate` (Datetime) 
- `endDate` (Datetime) 
- `language` (Language) 

## Entity Relationships (Foreign Keys)
- **OneToOne**: `Country.region` -> `Region.country`
- **OneToOne**: `Location.country` -> `Country.location`
- **OneToOne**: `Department.location` -> `Location.department`
- **OneToMany**: `Department.employee` -> `Employee.department`
- **OneToMany**: `Employee.job` -> `Job.employee`
- **OneToMany**: `Job.task` -> `Task.job`
- **ManyToOne**: `JobHistory.job` -> `Job.jobHistories`
- **ManyToOne**: `JobHistory.department` -> `Department.jobHistories`
- **ManyToOne**: `JobHistory.employee` -> `Employee.jobHistories`

