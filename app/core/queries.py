from __future__ import annotations

TRD_BUY_PAGE_QUERY = """
query TrdBuyPage($filter: TrdBuyFiltersInput, $limit: Int!, $after: Int) {
  TrdBuy(filter: $filter, limit: $limit, after: $after) {
    id
    publishDate
    lastUpdateDate
    indexDate
    refBuyStatusId
  }
}
"""

TRD_BUY_DETAILS_QUERY = """
query TrdBuyDetails($ids: [Int], $limit: Int!, $after: Int) {
  TrdBuy(filter: {id: $ids}, limit: $limit, after: $after) {
    id
    numberAnno
    nameRu
    nameKz
    totalSum
    countLots
    refTradeMethodsId
    refSubjectTypeId
    customerBin
    customerPid
    customerNameRu
    customerNameKz
    orgBin
    orgPid
    orgNameRu
    orgNameKz
    refBuyStatusId
    startDate
    repeatStartDate
    repeatEndDate
    endDate
    publishDate
    itogiDatePublic
    refTypeTradeId
    disablePersonId
    discusStartDate
    discusEndDate
    idSupplier
    biinSupplier
    parentId
    singlOrgSign
    isLightIndustry
    isConstructionWork
    refSpecPurchaseTypeId
    lastUpdateDate
    finYear
    kato
    systemId
    indexDate
    Organizer {
      pid
      bin
      iin
      inn
      unp
      name
      nameRu
      nameKz
      fullName
      fullNameRu
      fullNameKz
      email
      phone
      website
      lastUpdateDate
      countryCode
      katoList
      qvazi
      customer
      organizer
      supplier
      typeSupplier
      krpCode
      year
      markResident
      systemId
      indexDate
    }
    Files {
      id
      objectId
      filePath
      originalName
      nameRu
      nameKz
      indexDate
      systemId
    }
  }
}
"""

LOTS_BY_BUY_IDS_QUERY = """
query LotsByBuyIds($buyIds: [Int], $limit: Int!, $after: Int) {
  Lots(filter: {trdBuyId: $buyIds}, limit: $limit, after: $after) {
    id
    lotNumber
    refLotStatusId
    lastUpdateDate
    unionLots
    count
    amount
    nameRu
    nameKz
    descriptionRu
    descriptionKz
    customerId
    customerBin
    customerNameRu
    customerNameKz
    trdBuyNumberAnno
    trdBuyId
    dumping
    refTradeMethodsId
    refBuyTradeMethodsId
    psdSign
    consultingServices
    pointList
    enstruList
    plnPointKatoList
    singlOrgSign
    isLightIndustry
    isConstructionWork
    disablePersonId
    isDeleted
    systemId
    indexDate
    Files {
      id
      objectId
      filePath
      originalName
      nameRu
      nameKz
      indexDate
      systemId
    }
  }
}
"""

PLANS_BY_IDS_QUERY = """
query PlansByIds($ids: [Int], $limit: Int!, $after: Int) {
  Plans(filter: {id: $ids}, limit: $limit, after: $after) {
    id
    rootrecordId
    sysSubjectsId
    sysOrganizatorId
    subjectBiin
    subjectNameRu
    subjectNameKz
    nameRu
    nameKz
    count
    price
    amount
    refUnitsCode
    refTradeMethodsId
    refSubjectTypeId
    refEnstruCode
    refFinsourceId
    refAbpCode
    isQvazi
    dateCreate
    timestamp
    isActive
    activeActId
    systemId
    indexDate
  }
}
"""

TRD_APPS_BY_BUY_ID_QUERY = """
query TrdAppsByBuyId($buyId: Int, $limit: Int!, $after: Int) {
  TrdApp(filter: {buyId: $buyId}, limit: $limit, after: $after) {
    id
    buyId
    supplierId
    crFio
    modFio
    supplierBinIin
    protId
    protNumber
    dateApply
    systemId
    indexDate
    AppLots {
      id
      appId
      lotId
      pointList
      statusId
      price
      amount
      discountValue
      discountPrice
      systemId
      indexDate
    }
  }
}
"""

RECENT_LOTS_DELTA_QUERY = """
query RecentLotsDelta($filter: LotsFiltersInput, $limit: Int!, $after: Int) {
  Lots(filter: $filter, limit: $limit, after: $after) {
    id
    trdBuyId
    lastUpdateDate
    indexDate
  }
}
"""

RECENT_PLANS_DELTA_QUERY = """
query RecentPlansDelta($filter: PlansFiltersInput, $limit: Int!, $after: Int) {
  Plans(filter: $filter, limit: $limit, after: $after) {
    id
    timestamp
    indexDate
  }
}
"""